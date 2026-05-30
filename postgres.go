package gocdc

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/jackc/pgx/v5/pgtype"
)

type PostgresSource struct {
	config        PostgresConfig
	conn          *pgconn.PgConn
	clientXLogPos pglogrepl.LSN
	typeMap       *pgtype.Map
	relations     map[uint32]*pglogrepl.RelationMessage
}

func NewPostgresSource(cfg PostgresConfig) *PostgresSource {
	return &PostgresSource{
		config:    cfg,
		typeMap:   pgtype.NewMap(),
		relations: make(map[uint32]*pglogrepl.RelationMessage),
	}
}

func (s *PostgresSource) Connect(ctx context.Context) error {
	conn, err := pgconn.Connect(ctx, s.config.URI)
	if err != nil {
		return fmt.Errorf("failed to connect to PostgreSQL: %w", err)
	}
	s.conn = conn
	return nil
}

func (s *PostgresSource) InitReplication(ctx context.Context) error {
	sysident, err := pglogrepl.IdentifySystem(ctx, s.conn)
	if err != nil {
		return fmt.Errorf("IdentifySystem failed: %w", err)
	}
	slog.Info("Identified system",
		slog.String("system_id", sysident.SystemID),
		slog.Int64("timeline", int64(sysident.Timeline)),
		slog.String("xlog_pos", sysident.XLogPos.String()),
		slog.String("dbname", sysident.DBName),
	)

	s.clientXLogPos = sysident.XLogPos

	// Create replication slot if not exists. We ignore errors here assuming it might exist,
	// or we can explicitly try to create it.
	_, err = pglogrepl.CreateReplicationSlot(ctx, s.conn, s.config.SlotName, "pgoutput", pglogrepl.CreateReplicationSlotOptions{SnapshotAction: "NOEXPORT_SNAPSHOT"})
	if err != nil {
		if pgErr, ok := err.(*pgconn.PgError); ok && pgErr.Code == "42710" {
			// Slot already exists, ignore
			slog.Info("Replication slot already exists", slog.String("slot_name", s.config.SlotName))
		} else {
			return fmt.Errorf("CreateReplicationSlot failed: %w", err)
		}
	}

	return nil
}

func (s *PostgresSource) StartStreaming(ctx context.Context, events chan<- ChangeEvent) error {
	pluginArguments := []string{"proto_version '1'", fmt.Sprintf("publication_names '%s'", s.config.PublicationName)}

	err := pglogrepl.StartReplication(ctx, s.conn, s.config.SlotName, s.clientXLogPos, pglogrepl.StartReplicationOptions{PluginArgs: pluginArguments})
	if err != nil {
		return fmt.Errorf("StartReplication failed: %w", err)
	}

	standbyMessageTimeout := s.config.StandbyTimeout
	if standbyMessageTimeout == 0 {
		standbyMessageTimeout = time.Second * 10
	}

	nextStandbyMessageDeadline := time.Now().Add(standbyMessageTimeout)

	for {
		if time.Now().After(nextStandbyMessageDeadline) {
			err := pglogrepl.SendStandbyStatusUpdate(ctx, s.conn, pglogrepl.StandbyStatusUpdate{
				WALWritePosition: s.clientXLogPos,
			})
			if err != nil {
				return fmt.Errorf("SendStandbyStatusUpdate failed: %w", err)
			}
			nextStandbyMessageDeadline = time.Now().Add(standbyMessageTimeout)
		}

		ctxTimeout, cancel := context.WithDeadline(ctx, nextStandbyMessageDeadline)
		rawMsg, err := s.conn.ReceiveMessage(ctxTimeout)
		cancel()

		if err != nil {
			if pgconn.Timeout(err) {
				continue
			}
			return fmt.Errorf("ReceiveMessage failed: %w", err)
		}

		if errMsg, ok := rawMsg.(*pgproto3.ErrorResponse); ok {
			return fmt.Errorf("received Postgres error: %s", errMsg.Message)
		}

		msg, ok := rawMsg.(*pgproto3.CopyData)
		if !ok {
			slog.Warn("Received unexpected message", slog.String("type", fmt.Sprintf("%T", rawMsg)))
			continue
		}

		switch msg.Data[0] {
		case pglogrepl.PrimaryKeepaliveMessageByteID:
			pkm, err := pglogrepl.ParsePrimaryKeepaliveMessage(msg.Data[1:])
			if err != nil {
				slog.Error("ParsePrimaryKeepaliveMessage failed", "error", err)
				continue
			}
			if pkm.ReplyRequested {
				nextStandbyMessageDeadline = time.Time{}
			}

		case pglogrepl.XLogDataByteID:
			xld, err := pglogrepl.ParseXLogData(msg.Data[1:])
			if err != nil {
				slog.Error("ParseXLogData failed", "error", err)
				continue
			}

			logicalMsg, err := pglogrepl.Parse(xld.WALData)
			if err != nil {
				slog.Error("Parse logical replication message failed", "error", err)
				continue
			}

			s.handleLogicalMessage(logicalMsg, uint64(xld.WALStart), events)
			s.clientXLogPos = xld.WALStart + pglogrepl.LSN(len(xld.WALData))
		}
	}
}

func (s *PostgresSource) handleLogicalMessage(msg pglogrepl.Message, lsn uint64, events chan<- ChangeEvent) {
	switch v := msg.(type) {
	case *pglogrepl.RelationMessage:
		s.relations[v.RelationID] = v
	case *pglogrepl.InsertMessage:
		rel, ok := s.relations[v.RelationID]
		if !ok {
			return
		}
		data := s.decodeTuple(rel, v.Tuple)
		events <- ChangeEvent{
			Operation: "INSERT",
			Schema:    rel.Namespace,
			Table:     rel.RelationName,
			LSN:       lsn,
			Timestamp: time.Now(),
			Data:      data,
		}
	case *pglogrepl.UpdateMessage:
		rel, ok := s.relations[v.RelationID]
		if !ok {
			return
		}
		data := s.decodeTuple(rel, v.NewTuple)
		events <- ChangeEvent{
			Operation: "UPDATE",
			Schema:    rel.Namespace,
			Table:     rel.RelationName,
			LSN:       lsn,
			Timestamp: time.Now(),
			Data:      data,
		}
	case *pglogrepl.DeleteMessage:
		rel, ok := s.relations[v.RelationID]
		if !ok {
			return
		}
		data := s.decodeTuple(rel, v.OldTuple)
		events <- ChangeEvent{
			Operation: "DELETE",
			Schema:    rel.Namespace,
			Table:     rel.RelationName,
			LSN:       lsn,
			Timestamp: time.Now(),
			Data:      data,
		}
	}
}

func (s *PostgresSource) decodeTuple(rel *pglogrepl.RelationMessage, tuple *pglogrepl.TupleData) map[string]interface{} {
	data := make(map[string]interface{})
	for i, col := range tuple.Columns {
		colName := rel.Columns[i].Name
		switch col.DataType {
		case 'n': // null
			data[colName] = nil
		case 'u': // unchanged toast
			// keep it empty or signify unchanged
		case 't': // text
			data[colName] = string(col.Data)
		case 'b': // binary
			data[colName] = string(col.Data)
		}
	}
	return data
}

func (s *PostgresSource) Close(ctx context.Context) {
	if s.conn != nil {
		s.conn.Close(ctx)
	}
}

// AckLSN acknowledges that an LSN has been processed
func (s *PostgresSource) AckLSN(lsn uint64) {
	// In a real implementation, you might want to track this asynchronously
	// or update s.clientXLogPos. For this simple model, we update the clientXLogPos
	// so the next standby message will acknowledge it.
	s.clientXLogPos = pglogrepl.LSN(lsn)
}

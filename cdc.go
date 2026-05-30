package gocdc

import (
	"context"
	"fmt"
	"log/slog"
)

// Engine is the main coordinator for the CDC process.
type Engine struct {
	config Config
	source *PostgresSource
	sink   *KafkaSink
}

// NewEngine creates a new CDC Engine.
func NewEngine(cfg Config) *Engine {
	return &Engine{
		config: cfg,
		source: NewPostgresSource(cfg.Postgres),
		sink:   NewKafkaSink(cfg.Kafka),
	}
}

// Start begins the CDC process. It blocks until the context is canceled or an error occurs.
func (e *Engine) Start(ctx context.Context) error {
	slog.Info("Starting CDC Engine...")

	// Connect to Postgres
	err := e.source.Connect(ctx)
	if err != nil {
		return fmt.Errorf("failed to connect to source: %w", err)
	}
	defer e.source.Close(context.Background())

	// Initialize Replication
	err = e.source.InitReplication(ctx)
	if err != nil {
		return fmt.Errorf("failed to init replication: %w", err)
	}

	defer func() {
		if err := e.sink.Close(); err != nil {
			slog.Error("Error closing Kafka sink", "error", err)
		}
	}()

	events := make(chan ChangeEvent, 100)
	errChan := make(chan error, 1)

	// Start Postgres streaming in a goroutine
	go func() {
		errChan <- e.source.StartStreaming(ctx, events)
	}()

	slog.Info("CDC Engine started successfully, streaming events...")

	for {
		select {
		case <-ctx.Done():
			slog.Info("CDC Engine stopping due to context cancellation...")
			return nil
		case err := <-errChan:
			if err != nil {
				return fmt.Errorf("streaming error: %w", err)
			}
			return nil
		case event := <-events:
			// Write to Kafka
			err := e.sink.Write(ctx, event)
			if err != nil {
				return fmt.Errorf("failed to write to sink: %w", err)
			}
			// Acknowledge LSN back to source so replication slot can advance
			e.source.AckLSN(event.LSN)

			slog.Info("Processed event",
				slog.String("operation", event.Operation),
				slog.String("schema", event.Schema),
				slog.String("table", event.Table),
				slog.Uint64("lsn", event.LSN),
				slog.Any("data", event.Data),
			)
		}
	}
}

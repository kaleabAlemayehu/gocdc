package main

import (
	"context"
	"encoding/json"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/segmentio/kafka-go"
)

func main() {
	// Initialize a default structured JSON logger
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	slog.SetDefault(logger)

	slog.Info("Starting Go Kafka Consumer...")

	// Configure reader directly on Partition 0 to bypass Consumer Group Coordinator
	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers:   []string{"localhost:9092"},
		Topic:     "cdc_events",
		Partition: 0,
		MaxBytes:  10e6, // 10MB
	})
	defer r.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Handle graceful shutdown
	go func() {
		sigChan := make(chan os.Signal, 1)
		signal.Notify(sigChan, os.Interrupt, syscall.SIGTERM)
		<-sigChan
		slog.Info("Interrupt received, shutting down consumer...")
		cancel()
	}()

	slog.Info("Listening for CDC events on 'cdc_events'...")

	for {
		m, err := r.ReadMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			slog.Error("Failed to read message from Kafka", "error", err)
			continue
		}

		// Unmarshal the payload for structured logging
		var event map[string]interface{}
		if err := json.Unmarshal(m.Value, &event); err != nil {
			slog.Warn("Received non-JSON message", "key", string(m.Key), "value", string(m.Value))
			continue
		}

		slog.Info("Received CDC Event from Kafka",
			slog.String("key", string(m.Key)),
			slog.Any("event", event),
		)
	}
}

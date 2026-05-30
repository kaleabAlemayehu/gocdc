package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/kaleabAlemayehu/gocdc"
)

func main() {
	// Initialize a default structured JSON logger
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	slog.SetDefault(logger)

	// Configure the CDC engine via code
	cfg := gocdc.Config{
		Postgres: gocdc.PostgresConfig{
			URI:             "postgres://postgres:password@localhost:5432/postgres?replication=database",
			PublicationName: "gocdc_pub",
			SlotName:        "gocdc_slot",
			StandbyTimeout:  10 * time.Second,
		},
		Kafka: gocdc.KafkaConfig{
			Brokers: []string{"localhost:9092"},
			Topic:   "cdc_events",
		},
	}

	engine := gocdc.NewEngine(cfg)

	// Context with cancellation on interrupt
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Handle graceful shutdown
	go func() {
		sigChan := make(chan os.Signal, 1)
		signal.Notify(sigChan, os.Interrupt, syscall.SIGTERM)
		<-sigChan
		slog.Info("Interrupt received, shutting down...")
		cancel()
	}()

	// Start the engine (this is a blocking call)
	if err := engine.Start(ctx); err != nil {
		slog.Error("CDC engine failed", "error", err)
		os.Exit(1)
	}
}

package gocdc

import (
	"time"
)

// Config holds the configuration for the CDC engine.
type Config struct {
	Postgres PostgresConfig
	Kafka    KafkaConfig
}

// PostgresConfig holds the configuration for connecting to PostgreSQL.
type PostgresConfig struct {
	// Connection string, e.g., "postgres://user:password@localhost:5432/dbname?replication=database"
	URI             string
	PublicationName string
	SlotName        string
	// Optional: StandbyTimeout is the interval to send keepalive messages to Postgres. Default is 10s.
	StandbyTimeout time.Duration
}

// KafkaConfig holds the configuration for connecting to Kafka.
type KafkaConfig struct {
	Brokers []string
	Topic   string
}

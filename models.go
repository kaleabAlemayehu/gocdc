package gocdc

import "time"

// ChangeEvent represents a single row change (INSERT, UPDATE, DELETE).
type ChangeEvent struct {
	Operation string                 `json:"operation"` // "INSERT", "UPDATE", "DELETE"
	Schema    string                 `json:"schema"`
	Table     string                 `json:"table"`
	LSN       uint64                 `json:"lsn"` // Log Sequence Number
	Timestamp time.Time              `json:"timestamp"`
	Data      map[string]interface{} `json:"data"` // Column values
}

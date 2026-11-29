// Package source describes the scoring audit stream and its durable ingestion records.
package source

import (
	"encoding/json"
	"time"
)

// Operation is the business operation recorded by the scoring application.
type Operation string

const (
	OperationCreate Operation = "create"
	OperationUpdate Operation = "update"
	OperationDelete Operation = "delete"
)

// LogStatus describes the source operation's outcome, independently of delivery.
type LogStatus string

const (
	LogSuccess LogStatus = "success"
	LogFailed  LogStatus = "failed"
)

// Installation identifies one scoring database across worker restarts.
// Connection credentials are supplied through service configuration.
type Installation struct {
	ID            string
	Name          string
	InitializedAt *time.Time
	CreatedAt     time.Time
}

// AuditLog mirrors the shared scoring log contract.
// CreatedAtUnixMS preserves the source's Float timestamp representation.
// Increment is source metadata and does not establish synchronization order.
type AuditLog struct {
	ID              string          `json:"id"`
	Operation       Operation       `json:"operation"`
	Status          LogStatus       `json:"status"`
	Message         *string         `json:"message"`
	Data            json.RawMessage `json:"data"`
	ReferenceTable  string          `json:"reference_table"`
	ReferenceColumn string          `json:"reference_column"`
	ReferenceValue  string          `json:"reference_value"`
	CreatedAtUnixMS float64         `json:"created_at"`
	Increment       int             `json:"increment"`
	Processed       bool            `json:"processed"`
}

// ReceiptStatus describes worker ingestion and acknowledgment of a successful log.
type ReceiptStatus string

const (
	ReceiptPending   ReceiptStatus = "pending"
	ReceiptCompleted ReceiptStatus = "completed"
	ReceiptIgnored   ReceiptStatus = "ignored"
)

// IgnoreReason records why a successful log has no delivery obligations.
type IgnoreReason string

const (
	IgnoreHistoricalBaseline IgnoreReason = "historical_baseline"
	IgnoreUnselectedTable    IgnoreReason = "unselected_table"
)

// ChangeOperation is the destination action captured for repeatable retries.
type ChangeOperation string

const (
	ChangeUpsert ChangeOperation = "upsert"
	ChangeDelete ChangeOperation = "delete"
)

// RecordChange captures a destination-ready row or a deletion key once at ingestion.
// Row contains full database values rather than the audit payload's redacted fields.
// It must be protected as source data and never printed in worker logs.
type RecordChange struct {
	Operation  ChangeOperation
	Schema     string
	Table      string
	KeyColumn  string
	KeyValue   string
	Row        json.RawMessage
	CapturedAt time.Time
}

// RecordNode freezes a prerequisite row without exposing it in management responses.
type RecordNode struct {
	Table string          `json:"table"`
	Row   json.RawMessage `json:"row"`
}

// Receipt freezes one log and its source row before acknowledging the source.
// Sequence is a durable ingestion order; IDs and source timestamps are not commit cursors.
// Deliveries created in the same service transaction define its destination set.
// SourceAcknowledgedAt is set only after the source processed flag is written.
type Receipt struct {
	SourceTransaction    string
	Dependencies         []RecordNode
	ID                   string
	SourceID             string
	Sequence             int64
	Log                  AuditLog
	Change               *RecordChange
	Status               ReceiptStatus
	IgnoreReason         *IgnoreReason
	ReceivedAt           time.Time
	CompletedAt          *time.Time
	SourceAcknowledgedAt *time.Time
}

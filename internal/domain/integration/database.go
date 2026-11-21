// Package integration describes database destinations and their verified configuration.
package integration

import "time"

// TLSMode controls certificate verification for a PostgreSQL connection.
type TLSMode string

const (
	TLSDisabled   TLSMode = "disable"
	TLSVerifyFull TLSMode = "verify-full"
)

// Database identifies a destination and its current configuration revision.
// Enabled controls new delivery intake. Existing obligations remain durable.
type Database struct {
	ID                string
	SourceID          string
	Name              string
	Enabled           bool
	CurrentRevisionID string
	CreatedAt         time.Time
	UpdatedAt         time.Time
}

// Connection contains persistent connection settings with encrypted credentials.
// It is a storage model and must never be serialized directly as an API response.
type Connection struct {
	Host               string
	Port               int
	Database           string
	Username           string
	PasswordCiphertext []byte
	TLSMode            TLSMode
	ConnectTimeoutSecs int
}

// Revision freezes verified connection, table selection and retry settings.
// Existing deliveries reference their original revision when settings change.
// The application layer atomically selects a new active revision after testing it.
type Revision struct {
	ID               string
	DatabaseID       string
	Number           int
	Connection       Connection
	RetryPolicy      RetryPolicy
	ConnectionTestID string
	CreatedAt        time.Time
}

// TableSelection selects an allowlisted source table for one configuration revision.
// Phase one uses matching table names and schemas in the destination.
type TableSelection struct {
	RevisionID string
	Schema     string
	Table      string
}

// BootstrapStatus tracks the initial database copy and capture handoff.
type BootstrapStatus string

const (
	BootstrapRequired   BootstrapStatus = "required"
	BootstrapCopying    BootstrapStatus = "copying"
	BootstrapCatchingUp BootstrapStatus = "catching_up"
	BootstrapReady      BootstrapStatus = "ready"
	BootstrapFailed     BootstrapStatus = "failed"
)

// Bootstrap describes a destination's initial copy and incoming-change activation.
// StartedAt is operational metadata, not a timestamp cutoff for reading source logs.
// Historical membership must come from the consistent copy/capture handoff.
type Bootstrap struct {
	DatabaseID       string
	RevisionID       string
	Status           BootstrapStatus
	StartedAt        *time.Time
	CompletedAt      *time.Time
	LastErrorCode    *string
	LastErrorMessage *string
}

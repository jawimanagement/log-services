// Package integrations owns verified database configuration and immutable revisions.
package integrations

import (
	"context"
	"time"
)

// Settings are supplied by an administrator; passwords are never part of a read model.
type Settings struct {
	ID                 string   `json:"id,omitempty"`
	BaseRevisionID     string   `json:"base_revision_id,omitempty"`
	Name               string   `json:"name"`
	Host               string   `json:"host"`
	Port               int      `json:"port"`
	DatabaseName       string   `json:"database_name"`
	Username           string   `json:"username"`
	Password           string   `json:"password,omitempty"`
	UseStoredPassword  bool     `json:"use_stored_password"`
	TLSMode            string   `json:"tls_mode"`
	ConnectTimeoutSecs int      `json:"connect_timeout_secs"`
	Tables             []string `json:"tables"`
	MaxAttempts        int      `json:"max_attempts"`
	InitialDelaySecs   int      `json:"initial_delay_secs"`
	MaxDelaySecs       int      `json:"max_delay_secs"`
}

// SaveRequest binds a revision to a successful, unused test of these exact settings.
type SaveRequest struct {
	Settings
	TestID string `json:"test_id"`
}

// Detail contains editable connection identifiers and selections, with no password or ciphertext.
type Detail struct {
	ID                 string   `json:"id"`
	RevisionID         string   `json:"revision_id"`
	RevisionNumber     int      `json:"revision_number"`
	Name               string   `json:"name"`
	Host               string   `json:"host"`
	Port               int      `json:"port"`
	DatabaseName       string   `json:"database_name"`
	Username           string   `json:"username"`
	TLSMode            string   `json:"tls_mode"`
	ConnectTimeoutSecs int      `json:"connect_timeout_secs"`
	Tables             []string `json:"tables"`
	MaxAttempts        int      `json:"max_attempts"`
	InitialDelaySecs   int      `json:"initial_delay_secs"`
	MaxDelaySecs       int      `json:"max_delay_secs"`
	PasswordSet        bool     `json:"password_set"`
	Enabled            bool     `json:"enabled"`
}

// Stored keeps the encrypted credential inside the service boundary.
type Stored struct {
	Detail
	Ciphertext []byte
}

// Column is the structural contract checked before future row delivery.
type Column struct {
	Name, Type       string
	NotNull, Primary bool
}

// Table is an allowlisted source table; column metadata stays internal to the service.
type Table struct {
	Name        string   `json:"name"`
	Schema      string   `json:"schema"`
	ColumnCount int      `json:"column_count"`
	Columns     []Column `json:"-"`
}

// TestResult reports a sanitized outcome without returning submitted credentials.
type TestResult struct {
	ID        string    `json:"test_id"`
	Passed    bool      `json:"passed"`
	ExpiresAt time.Time `json:"expires_at"`
	ErrorCode string    `json:"error_code,omitempty"`
	Message   string    `json:"message"`
}

// TestRecord is the persisted proof required to save a revision.
type TestRecord struct {
	TestResult
	SourceID, Fingerprint string
}

// Revision is the complete immutable insert produced by the application layer.
type Revision struct {
	Settings                                                Settings
	SourceID, RevisionID, Fingerprint, TestID, SourceSchema string
	Ciphertext                                              []byte
}

// Store selects only source registration, verification and revision persistence methods.
type Store interface {
	EnsureSource(context.Context, string, string) error
	LoadIntegration(context.Context, string, string) (Stored, error)
	RecordTest(context.Context, TestRecord) error
	SaveIntegration(context.Context, Revision) (Detail, error)
}

// Catalog reads supported source tables without migrating or changing the source database.
type Catalog interface {
	Tables(context.Context) ([]Table, error)
}

// Probe validates the target connection, schema compatibility and write grants without writing rows.
type Probe interface {
	Check(context.Context, Settings, []Table) error
}

// Secrets binds ciphertext to its revision and fingerprints to a separate key purpose.
type Secrets interface {
	Encrypt(string, string) ([]byte, error)
	Decrypt([]byte, string) (string, error)
	Fingerprint([]byte) string
}

// Error carries a stable safe failure across application, storage and HTTP boundaries.
type Error struct {
	Status        int
	Code, Message string
}

// Error returns only the administrator-safe message.
func (e *Error) Error() string { return e.Message }

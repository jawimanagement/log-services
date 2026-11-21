package integration

import "time"

// TestOutcome records a connection and selected-schema validation result.
type TestOutcome string

const (
	TestPassed TestOutcome = "passed"
	TestFailed TestOutcome = "failed"
)

// ConnectionTest binds a short-lived test result to the exact submitted settings.
// Fingerprint is a keyed digest of connection credentials and table selection.
// Saving a revision requires a matching, passed, unexpired and unused test.
// Errors are sanitized; raw driver errors can include credentials.
type ConnectionTest struct {
	ID           string
	SourceID     string
	Fingerprint  string
	Outcome      TestOutcome
	ErrorCode    *string
	ErrorMessage *string
	CheckedAt    time.Time
	ExpiresAt    time.Time
	ConsumedAt   *time.Time
}

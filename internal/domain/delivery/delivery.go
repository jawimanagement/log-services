// Package delivery describes durable destination obligations and their attempt history.
package delivery

import "time"

// Status is the application's delivery state, independent of a River job's lifecycle.
type Status string

const (
	StatusQueued         Status = "queued"
	StatusProcessing     Status = "processing"
	StatusRetryWaiting   Status = "retry_waiting"
	StatusSucceeded      Status = "succeeded"
	StatusNeedsAttention Status = "needs_attention"
)

// Delivery assigns one source receipt to one destination exactly once.
// RetryCycle starts at one; manual retry increments it and resets AttemptCount.
// Attempts from earlier cycles remain available for operator review.
// No later delivery for the same source record may overtake an unresolved one.
type Delivery struct {
	ID               string
	ReceiptID        string
	DatabaseID       string
	RevisionID       string
	Status           Status
	RetryCycle       int
	AttemptCount     int
	NextAttemptAt    *time.Time
	LastErrorCode    *string
	LastErrorMessage *string
	CreatedAt        time.Time
	UpdatedAt        time.Time
	CompletedAt      *time.Time
}

// DestinationReceipt is committed on the destination alongside the copied change.
// Its source identity and log identity prevent duplicate effects after a worker crash.
type DestinationReceipt struct {
	SourceID  string
	LogID     string
	AppliedAt time.Time
}

package delivery

import "time"

// AttemptOutcome records the observed result of one delivery execution.
type AttemptOutcome string

const (
	AttemptRunning        AttemptOutcome = "running"
	AttemptSucceeded      AttemptOutcome = "succeeded"
	AttemptTransientError AttemptOutcome = "transient_error"
	AttemptPermanentError AttemptOutcome = "permanent_error"
	AttemptInterrupted    AttemptOutcome = "interrupted"
)

// Attempt records executions that consume the retry budget, including interrupted work.
// Waiting for ordering dependencies or a paused service does not start an attempt.
// LeaseExpiresAt permits recovery of an attempt abandoned by a crashed worker.
// An expired worker must be fenced by the attempt ID before acknowledging completion.
type Attempt struct {
	ID             string
	DeliveryID     string
	RetryCycle     int
	Number         int
	WorkerID       string
	Outcome        AttemptOutcome
	StartedAt      time.Time
	LeaseExpiresAt time.Time
	FinishedAt     *time.Time
	ErrorCode      *string
	ErrorMessage   *string
}

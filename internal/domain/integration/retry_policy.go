package integration

const (
	// DefaultMaxAttempts includes the initial attempt and its two possible retries.
	DefaultMaxAttempts = 3
	// DefaultInitialDelaySecs is the first retry delay before jitter is applied.
	DefaultInitialDelaySecs = 5
	// DefaultMaxDelaySecs caps retry delays during repeated temporary failures.
	DefaultMaxDelaySecs = 300
)

// RetryPolicy is stored per destination revision and applied to each retry cycle.
// Temporary failures use exponential backoff with jitter, capped by MaxDelaySecs.
// Permanent failures can require attention before the attempt budget is exhausted.
type RetryPolicy struct {
	MaxAttempts      int
	InitialDelaySecs int
	MaxDelaySecs     int
}

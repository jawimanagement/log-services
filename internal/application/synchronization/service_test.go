package synchronization

import (
	"testing"
	"time"
)

// TestRetryDelay verifies exponential backoff never exceeds the configured cap.
func TestRetryDelay(t *testing.T) {
	for _, tc := range []struct {
		attempt int
		want    time.Duration
	}{{1, 5 * time.Second}, {2, 10 * time.Second}, {3, 20 * time.Second}, {20, 300 * time.Second}} {
		if got := RetryDelay(tc.attempt, 5, 300); got != tc.want {
			t.Fatalf("attempt %d: %s", tc.attempt, got)
		}
	}
}

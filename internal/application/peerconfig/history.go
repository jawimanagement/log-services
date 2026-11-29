package peerconfig

import (
	"context"
	"time"
)

// DeliveryAttempt is one outbound forwarding attempt; Ordinal (retry cycle × 10 000 + attempt) is the cursor.
type DeliveryAttempt struct {
	Ordinal       int        `json:"ordinal"`
	RetryCycle    int        `json:"retry_cycle"`
	AttemptNumber int        `json:"attempt_number"`
	StatusCheck   bool       `json:"status_check"`
	Outcome       string     `json:"outcome"`
	StartedAt     time.Time  `json:"started_at"`
	FinishedAt    *time.Time `json:"finished_at"`
	ErrorCode     *string    `json:"error_code"`
}

// DeliveryAttemptPage returns newest attempts first with an exclusive cursor for older ones.
type DeliveryAttemptPage struct {
	Items      []DeliveryAttempt `json:"items"`
	NextBefore *int              `json:"next_before"`
}

// PullAttempt is one cloud read or acknowledgment claim.
type PullAttempt struct {
	ClaimNumber int        `json:"claim_number"`
	Kind        string     `json:"kind"`
	Outcome     string     `json:"outcome"`
	StartedAt   time.Time  `json:"started_at"`
	FinishedAt  *time.Time `json:"finished_at"`
	ErrorCode   *string    `json:"error_code"`
}

// PullAttemptPage returns newest claims first with an exclusive cursor for older ones.
type PullAttemptPage struct {
	Items      []PullAttempt `json:"items"`
	NextBefore *int          `json:"next_before"`
}

// HistoryStore reads bounded attempt history; it exposes no payloads, endpoints or credentials.
type HistoryStore interface {
	ForwardingHistory(context.Context, string, int) (DeliveryAttemptPage, error)
	PullHistory(context.Context, string, int) (PullAttemptPage, error)
}

// ForwardingHistory pages one delivery obligation's attempts, newest first (25 per page).
func (s *Service) ForwardingHistory(ctx context.Context, id string, before int) (DeliveryAttemptPage, error) {
	store, ok := s.Store.(HistoryStore)
	if !ok || !idPattern.MatchString(id) || before < 0 {
		return DeliveryAttemptPage{}, invalid("Invalid delivery or history cursor")
	}
	return store.ForwardingHistory(ctx, id, before)
}

// PullHistory pages one cloud pull's claims, newest first (25 per page).
func (s *Service) PullHistory(ctx context.Context, id string, before int) (PullAttemptPage, error) {
	store, ok := s.Store.(HistoryStore)
	if !ok || !idPattern.MatchString(id) || before < 0 {
		return PullAttemptPage{}, invalid("Invalid pull or history cursor")
	}
	return store.PullHistory(ctx, id, before)
}

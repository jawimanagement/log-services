// Package synchronization owns capture, delivery and bootstrap orchestration without database frameworks.
package synchronization

import (
	"context"
	"encoding/json"
	"github.com/jawimanagement/log-services/internal/domain/source"
	"time"
)

// Node freezes a row and its foreign-key prerequisites inside a source transaction.
type Node = source.RecordNode

// Change groups one source audit with its frozen data.
type Change struct {
	Log          source.AuditLog
	Row          json.RawMessage
	Dependencies []Node
}

// Group identifies an actual committed PostgreSQL transaction, never an HTTP request ID.
type Group struct {
	Transaction string
	Changes     []Change
}

// Source provides durable capture and completion acknowledgments.
type Source interface {
	Next(context.Context) (Group, error)
	MarkCaptured(context.Context, Group) error
	Acknowledge(context.Context, []string) error
}

// Ledger freezes destination obligations and exposes records safe to acknowledge.
type Ledger interface {
	Capture(context.Context, Group) error
	Acknowledgments(context.Context) ([]string, error)
	MarkAcknowledged(context.Context, []string) error
}

// Service coordinates the two database commits through replay-safe receipts.
type Service struct {
	Source Source
	Ledger Ledger
}

// Ingest drains a bounded number of complete transactions; each can be retried after a crash.
func (s *Service) Ingest(ctx context.Context) error {
	for range 20 {
		group, err := s.Source.Next(ctx)
		if err != nil {
			return err
		}
		if len(group.Changes) == 0 {
			break
		}
		if err := s.Ledger.Capture(ctx, group); err != nil {
			return err
		}
		if err := s.Source.MarkCaptured(ctx, group); err != nil {
			return err
		}
	}
	return s.Acknowledge(ctx)
}

// Acknowledge changes the source processed flag only after all frozen obligations completed.
func (s *Service) Acknowledge(ctx context.Context) error {
	ids, err := s.Ledger.Acknowledgments(ctx)
	if err != nil || len(ids) == 0 {
		return err
	}
	if err := s.Source.Acknowledge(ctx, ids); err != nil {
		return err
	}
	return s.Ledger.MarkAcknowledged(ctx, ids)
}

// Failure is a sanitized delivery classification used by retry policy and operator views.
type Failure struct {
	Code, Message string
	Permanent     bool
}

// Error returns only the safe operational message.
func (f *Failure) Error() string { return f.Message }

// RetryDelay applies capped exponential backoff; attempts include the initial execution.
func RetryDelay(attempt, initial, maximum int) time.Duration {
	delay := time.Duration(initial) * time.Second
	cap := time.Duration(maximum) * time.Second
	for i := 1; i < attempt && delay < cap; i++ {
		delay *= 2
	}
	if delay > cap {
		delay = cap
	}
	return delay
}

// DeliveryView exposes operational progress without source row contents or connection credentials.
type DeliveryView struct {
	ID            string     `json:"id"`
	DatabaseName  string     `json:"database_name"`
	Table         string     `json:"table"`
	Status        string     `json:"status"`
	Attempts      int        `json:"attempts"`
	Maximum       int        `json:"maximum"`
	Cycle         int        `json:"cycle"`
	ErrorCode     *string    `json:"error_code"`
	ErrorMessage  *string    `json:"error_message"`
	NextAttemptAt *time.Time `json:"next_attempt_at"`
}

package peersync

import (
	"context"
	"errors"

	domain "github.com/jawimanagement/log-services/internal/domain/peersync"
)

// LocalSource seals committed transaction facts and acknowledges capture separately from delivery.
type LocalSource interface {
	NextLocal(context.Context) (domain.Group, error)
	MarkLocalCaptured(context.Context, domain.Group) error
}

// LocalCapture coordinates source sealing and replay-safe service capture without a distributed transaction.
type LocalCapture struct {
	OriginNodeID string
	Source       LocalSource
	Ledger       Capture
}

// Drain persists complete local groups before acknowledging their journal, bounded to twenty per tick.
func (s LocalCapture) Drain(ctx context.Context) error {
	for range 20 {
		group, err := s.Source.NextLocal(ctx)
		if err != nil {
			return err
		}
		if group.ID == "" {
			return nil
		}
		if group.OriginNodeID != s.OriginNodeID {
			return errors.New("local peer identity differs from configured scoring source")
		}
		if err := group.Validate(); err != nil {
			return err
		}
		if err := s.Ledger.CaptureLocal(ctx, group); err != nil {
			return err
		}
		if err := s.Source.MarkLocalCaptured(ctx, group); err != nil {
			return err
		}
	}
	return nil
}

package peersync

import (
	"context"
	"errors"

	domain "github.com/jawimanagement/log-services/internal/domain/peersync"
)

// ApplyFailure classifies a safe application outcome without leaking row data or database diagnostics.
type ApplyFailure struct {
	State domain.ApplicationState
	Code  string
}

// Error exposes only the stable operator category.
func (e *ApplyFailure) Error() string { return e.Code }

// Claim fences one worker attempt; source effects are protected separately by a scoring receipt.
type Claim struct {
	ID    string
	Group domain.Group
}

// ReceiptLookup checks committed scoring truth before interrupted/exhausted work can be abandoned.
type ReceiptLookup interface {
	Receipt(context.Context, string, string, string) (*domain.ApplicationReceipt, error)
}

// ApplicationLedger owns claims and recoverable state independently of a scheduler or database library.
type ApplicationLedger interface {
	RecoveryCandidates(context.Context) ([]domain.ApplicationReceipt, error)
	ClaimApplication(context.Context) (*Claim, error)
	FailApplication(context.Context, Claim, ApplyFailure) error
	Complete(context.Context, domain.ApplicationReceipt) error
}

// ApplyingScoring combines only the two operations required by incoming orchestration.
type ApplyingScoring interface {
	Scoring
	ReceiptLookup
}

// Application coordinates two database commits using durable scoring receipts, not a distributed transaction.
type Application struct {
	Ledger  ApplicationLedger
	Scoring ApplyingScoring
}

// Drain reconciles committed effects first, then executes a bounded number of complete groups.
func (s Application) Drain(ctx context.Context) error {
	candidates, err := s.Ledger.RecoveryCandidates(ctx)
	if err != nil {
		return err
	}
	for _, candidate := range candidates {
		receipt, err := s.Scoring.Receipt(ctx, candidate.OriginNodeID, candidate.GroupID, candidate.Digest)
		if err != nil {
			return err
		}
		if receipt != nil {
			if err := s.Ledger.Complete(ctx, *receipt); err != nil {
				return err
			}
		}
	}
	for range 20 {
		if err := ctx.Err(); err != nil {
			return err
		}
		claim, err := s.Ledger.ClaimApplication(ctx)
		if err != nil {
			return err
		}
		if claim == nil {
			return nil
		}
		receipt, err := s.Scoring.Apply(ctx, claim.Group)
		if err == nil {
			if err := s.Ledger.Complete(ctx, receipt); err != nil {
				return err
			}
			continue
		}
		failure := ApplyFailure{State: domain.Received, Code: "TEMPORARY_STORAGE_ERROR"}
		var safe *ApplyFailure
		if errors.As(err, &safe) {
			failure = *safe
		}
		if ctx.Err() != nil {
			return ctx.Err()
		} // Leave the claim for receipt reconciliation after an ambiguous commit.
		if err := s.Ledger.FailApplication(ctx, *claim, failure); err != nil {
			return err
		}
	}
	return nil
}

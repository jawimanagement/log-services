package peersync

import (
	"context"
	"errors"

	domain "github.com/jawimanagement/log-services/internal/domain/peersync"
)

// PullClaim fences either a page download or acknowledgment without carrying any network secret.
type PullClaim struct {
	ID, PullID, PeerNodeID string
	Receipt                domain.FeedReceipt
	Acknowledge            bool
}

// PullConfiguration is trusted provisioning input; peer credentials and endpoint remain protected in storage.
type PullConfiguration struct {
	ID, PeerNodeID, CredentialRevisionID, InboundGrantRevisionID string
	SubscriptionID                                               string
	Generation                                                   uint64
	Scopes                                                       []domain.Scope
	Enabled                                                      bool
}

// PullLedger commits inbox membership and its reception cursor in the same local service transaction.
type PullLedger interface {
	ClaimPull(context.Context, string) (*PullClaim, error)
	ReceivePull(context.Context, PullClaim, domain.FeedPage) error
	CompletePullReceipt(context.Context, PullClaim, domain.FeedReceipt) error
	FailPull(context.Context, PullClaim, DeliveryFailure) error
}

// PullRemote resolves current protected connection settings at every bounded request.
type PullRemote interface {
	Fetch(context.Context, PullClaim) (domain.FeedPage, error)
	Acknowledge(context.Context, PullClaim) (domain.FeedReceipt, error)
}

// PullTransport is implemented by the HTTP adapter; credentials exist only in this short-lived infrastructure input.
type PullTransport interface {
	ReadFeed(context.Context, Connection, domain.Cursor) (domain.FeedPage, error)
	AcknowledgeFeed(context.Context, Connection, domain.FeedReceipt) (domain.FeedReceipt, error)
}

// Puller separates durable page reception from remote acknowledgment and local scoring application.
type Puller struct {
	Ledger PullLedger
	Remote PullRemote
	Worker string
}

// Once handles one recoverable stage; a crash after reception simply resends the same durable cursor receipt.
func (s Puller) Once(ctx context.Context) error {
	claim, err := s.Ledger.ClaimPull(ctx, s.Worker)
	if err != nil || claim == nil {
		return err
	}
	if claim.Acknowledge {
		var receipt domain.FeedReceipt
		receipt, err = s.Remote.Acknowledge(ctx, *claim)
		if err == nil {
			err = s.Ledger.CompletePullReceipt(ctx, *claim, receipt)
		}
	} else {
		var page domain.FeedPage
		page, err = s.Remote.Fetch(ctx, *claim)
		if err == nil {
			err = s.Ledger.ReceivePull(ctx, *claim, page)
		}
	}
	if err == nil || ctx.Err() != nil {
		return err
	}
	failure := DeliveryFailure{Code: "PULL_STORAGE_UNAVAILABLE", Waiting: true}
	var safe *DeliveryFailure
	if errors.As(err, &safe) {
		failure = *safe
	}
	return s.Ledger.FailPull(ctx, *claim, failure)
}

// FeedAcknowledgments persists monotonic subscriber receipts separately from cloud scoring effects.
type FeedAcknowledgments interface {
	AcknowledgeFeed(context.Context, Principal, domain.FeedReceipt) (domain.FeedReceipt, error)
}

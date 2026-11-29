package peersync

import (
	"context"
	"errors"
	"time"

	domain "github.com/jawimanagement/log-services/internal/domain/peersync"
)

// DeliveryFailure separates connectivity/backpressure from actual unsuccessful protocol processing.
type DeliveryFailure struct {
	Code       string
	Waiting    bool
	Attention  bool
	Revoked    bool
	RetryAfter time.Duration
}

// Error exposes a stable category without a URL, credential or remote response body.
func (e *DeliveryFailure) Error() string { return e.Code }

// ForwardClaim owns a fenced delivery or status check; it never carries decrypted credentials.
type ForwardClaim struct {
	ID, ForwardingID string
	Route            domain.RouteRevision
	Group            domain.Group
	Poll             bool
}

// ForwardLedger leases bounded work and stores remote acceptance independently of application.
type ForwardLedger interface {
	ClaimForward(context.Context, string) (*ForwardClaim, error)
	FinishForward(context.Context, ForwardClaim, domain.Acknowledgment) error
	FailForward(context.Context, ForwardClaim, DeliveryFailure) error
}

// ForwardDelivery rechecks current authorization for each send and read-only remote status request.
type ForwardDelivery interface {
	PeerDelivery
	Inspect(context.Context, domain.RouteRevision, domain.Group) (domain.Acknowledgment, error)
}

// Forwarder runs a single bounded unit, so source capture never waits for an offline destination.
type Forwarder struct {
	Ledger   ForwardLedger
	Delivery ForwardDelivery
	WorkerID string
}

// Once preserves durable uncertainty: expired requests are recovered by replaying the original identity.
func (s Forwarder) Once(ctx context.Context) error {
	_, err := s.Step(ctx)
	return err
}

// Step processes at most one ready delivery and reports whether one was claimed, so callers can drain a
// backlog sequentially (still one request at a time) instead of waiting a fixed interval per delivery.
func (s Forwarder) Step(ctx context.Context) (bool, error) {
	claim, err := s.Ledger.ClaimForward(ctx, s.WorkerID)
	if err != nil || claim == nil {
		return false, err
	}
	return true, s.process(ctx, claim)
}

// process sends or inspects one claimed delivery and records its outcome.
func (s Forwarder) process(ctx context.Context, claim *ForwardClaim) error {
	var err error
	var ack domain.Acknowledgment
	if claim.Poll {
		ack, err = s.Delivery.Inspect(ctx, claim.Route, claim.Group)
	} else {
		ack, err = s.Delivery.Send(ctx, claim.Route, claim.Group)
	}
	if err == nil && ack.ValidateFor(claim.Group) != nil {
		err = &DeliveryFailure{Code: "INVALID_ACKNOWLEDGMENT"}
	}
	if err == nil {
		return s.Ledger.FinishForward(ctx, *claim, ack)
	}
	if ctx.Err() != nil {
		return ctx.Err() // Retain the claim for bounded interrupted-request recovery.
	}
	failure := DeliveryFailure{Code: "DELIVERY_STORAGE_UNAVAILABLE", Waiting: true}
	var safe *DeliveryFailure
	if errors.As(err, &safe) {
		failure = *safe
	}
	return s.Ledger.FailForward(ctx, *claim, failure)
}

// Connection is short-lived transport input constructed only inside the protected infrastructure adapter.
type Connection struct {
	Endpoint, Credential string
	RequireTLS           bool
}

// PeerTransport owns bounded network exchange; the application never resolves stored secrets itself.
type PeerTransport interface {
	Exchange(context.Context, Connection, domain.Group, bool) (domain.Acknowledgment, error)
}

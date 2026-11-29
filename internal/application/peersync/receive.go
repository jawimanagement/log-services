package peersync

import (
	"context"

	domain "github.com/jawimanagement/log-services/internal/domain/peersync"
)

// Failure exposes stable codes only; infrastructure errors must never become a public message.
type Failure struct{ Code string }

// Error returns a safe category without captured rows, database details or credentials.
func (e *Failure) Error() string { return e.Code }

// Authentication verifies a credential revision and returns an identity derived from trusted storage.
// Secret is the decoded 32-byte random token; implementations must not persist or log it.
type Authentication interface {
	Authenticate(context.Context, string, []byte) (Principal, error)
}

// Receiver validates complete groups before replay-safe acceptance; no scoring effects occur here.
type Receiver struct{ Store Acceptance }

// InboxStatus returns only receipt metadata after checking current peer delegation for the stored group.
type InboxStatus interface {
	ReadAcknowledgment(context.Context, Principal, string, string) (domain.Acknowledgment, error)
}

// Inspect checks durable remote progress without submitting or applying a business change.
func (s Receiver) Inspect(ctx context.Context, actor Principal, origin, group string) (domain.Acknowledgment, error) {
	reader, ok := s.Store.(InboxStatus)
	if !ok {
		return domain.Acknowledgment{}, &Failure{Code: "RECEIVER_UNAVAILABLE"}
	}
	return reader.ReadAcknowledgment(ctx, actor, origin, group)
}

// Receive stores the inbox plus blocked forwarding atomically before a durable receipt can be returned.
func (s Receiver) Receive(ctx context.Context, actor Principal, group domain.Group) (domain.Acknowledgment, error) {
	if err := ValidateIncoming(group); err != nil {
		return domain.Acknowledgment{}, err
	}
	return s.Store.Accept(ctx, actor, group)
}

// ValidateIncoming rejects unsupported field/scope combinations before a durable inbox entry is created.
// Business value types, current ownership and dependencies are checked by the application worker in Step 5.
func ValidateIncoming(group domain.Group) error {
	if err := group.Validate(); err != nil {
		return &Failure{Code: "INVALID_GROUP"}
	}
	for _, change := range group.Changes {
		for field := range change.Fields {
			scope, ok := domain.FieldScope(change.Entity.Kind, field, change.Scope)
			if !ok || scope != change.Scope {
				return &Failure{Code: "INVALID_GROUP"}
			}
		}
	}
	return nil
}

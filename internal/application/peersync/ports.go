// Package peersync owns consumer-side synchronization ports; no runtime is wired in this model-review step.
package peersync

import (
	"context"

	domain "github.com/jawimanagement/log-services/internal/domain/peersync"
)

// Principal is trusted authentication output, never an identity taken from a request body.
type Principal struct {
	NodeID               string
	CredentialRevisionID string
}

// Authorization checks the complete group against current peer scopes and revocations.
type Authorization interface {
	AuthorizeGroup(context.Context, Principal, domain.Group) error
}

// Acceptance atomically stores the group and blocked forwarding obligations before returning receipt.
// Duplicate identity plus matching digest returns the existing acknowledgment; differing content conflicts.
// The implementation must serialize authorization revisions with acceptance and copy mutable input values.
type Acceptance interface {
	Accept(context.Context, Principal, domain.Group) (domain.Acknowledgment, error)
}

// Scoring applies ownership/version checks, effects and receipt in one scoring transaction.
// Replaying a matching receipt returns success without repeating effects; mismatch is a conflict.
type Scoring interface {
	Apply(context.Context, domain.Group) (domain.ApplicationReceipt, error)
}

// Completion records a verified scoring receipt and releases forwarding work in one service transaction.
// It is idempotent so a crash after scoring commit can be reconciled safely.
type Completion interface {
	Complete(context.Context, domain.ApplicationReceipt) error
}

// PeerDelivery sends one whole group; an acknowledgment must match origin, group ID and digest.
// Current route authorization is rechecked immediately before transmission.
type PeerDelivery interface {
	Send(context.Context, domain.RouteRevision, domain.Group) (domain.Acknowledgment, error)
}

// Feed retrieves bounded complete groups for the authenticated subscription; stale generations fail explicitly.
// Implementations enforce byte/count limits and commit-safe ordering; a page cannot silently skip expired history.
type Feed interface {
	Read(context.Context, Principal, domain.Cursor, PageLimit) (domain.FeedPage, error)
}

// PageLimit bounds count and bytes; a single oversized group is an explicit failure, never partial output.
type PageLimit struct {
	Groups int
	Bytes  int
}

// Reception commits complete downloaded groups and the reception cursor together in the service database.
// It must also freeze blocked forwarding obligations and reject mismatched digests before cursor advancement.
type Reception interface {
	ReceivePage(context.Context, Principal, domain.FeedPage) error
}

// Capture records stable origin IDs and routing membership for an already committed local group.
// The source captured marker advances only after this replay-safe service transaction succeeds.
type Capture interface {
	CaptureLocal(context.Context, domain.Group) error
}

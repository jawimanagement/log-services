package peersync

import (
	"errors"
	"time"
)

// ApplicationState is local scoring progress; received is already durable in the service database.
type ApplicationState string

const (
	Received       ApplicationState = "received"
	Applying       ApplicationState = "applying"
	Waiting        ApplicationState = "waiting_predecessor"
	Applied        ApplicationState = "applied"
	Conflict       ApplicationState = "conflict"
	NeedsAttention ApplicationState = "needs_attention"
)

// CanTransitionTo excludes terminal replay and requires explicit recovery from attention/conflict.
func (s ApplicationState) CanTransitionTo(next ApplicationState) bool {
	switch s {
	case Received:
		return next == Applying
	case Applying:
		return next == Applied || next == Waiting || next == Conflict || next == NeedsAttention
	case Waiting, Conflict, NeedsAttention:
		return next == Applying
	}
	return false
}

// ForwardState distinguishes received-but-unapplied groups from runnable delivery obligations.
type ForwardState string

const (
	ForwardBlocked   ForwardState = "blocked_application"
	ForwardQueued    ForwardState = "queued"
	ForwardSending   ForwardState = "sending"
	ForwardRetry     ForwardState = "retry_waiting"
	ForwardDelivered ForwardState = "delivered"
	ForwardAttention ForwardState = "needs_attention"
	ForwardRevoked   ForwardState = "revoked"
)

// CanTransitionTo releases forwarding only after local application and keeps revocation terminal.
func (s ForwardState) CanTransitionTo(next ForwardState, applied bool) bool {
	if next == ForwardRevoked {
		return s == ForwardBlocked || s == ForwardQueued || s == ForwardRetry || s == ForwardAttention
	}
	if !applied {
		return false
	}
	switch s {
	case ForwardBlocked:
		return next == ForwardQueued
	case ForwardQueued, ForwardRetry, ForwardAttention:
		return next == ForwardSending
	case ForwardSending:
		return next == ForwardDelivered || next == ForwardRetry || next == ForwardAttention || next == ForwardRevoked
	}
	return false
}

// Inbox retains provenance and safe diagnostics; Group payloads must never enter management list responses.
type Inbox struct {
	Group        Group
	SenderNodeID string
	State        ApplicationState
	ReceivedAt   time.Time
	AppliedAt    *time.Time
	ErrorCode    string
}

// ApplicationReceipt commits with scoring effects; its identity/digest fences crash replay.
type ApplicationReceipt struct {
	OriginNodeID string
	GroupID      string
	Digest       string
	AppliedAt    time.Time
}

// Forwarding freezes one peer obligation, whose delivered state means durable remote acceptance only.
type Forwarding struct {
	ID              string
	OriginNodeID    string
	GroupID         string
	RouteRevisionID string
	PeerNodeID      string
	State           ForwardState
	AttemptCount    int
	RetryCycle      int
}

// Acknowledgment states receipt separately from application; delivered is the sender's local obligation state.
type Acknowledgment struct {
	OriginNodeID string           `json:"origin_node_id"`
	GroupID      string           `json:"group_id"`
	Digest       string           `json:"digest"`
	State        ApplicationState `json:"state"`
	ErrorCode    string           `json:"error_code,omitempty"`
}

// ValidateFor binds a durable receipt to the exact transmitted content, not just a transport success code.
// A matching acknowledgment proves acceptance even when remote application is waiting or conflicted.
func (a Acknowledgment) ValidateFor(g Group) error {
	if err := g.Validate(); err != nil {
		return err
	}
	if a.OriginNodeID != g.OriginNodeID || a.GroupID != g.ID || a.Digest != g.Digest {
		return errors.New("acknowledgment identity/content mismatch")
	}
	switch a.State {
	case Received, Applying, Waiting, Applied, Conflict, NeedsAttention:
		return nil
	default:
		return errors.New("unknown acknowledgment state")
	}
}

// Ownership records the current authority fence and version for one entity/ownership scope.
// Deleted retains a tombstone, so a late patch cannot silently recreate an older record.
type Ownership struct {
	EventID     string
	Entity      Entity
	Scope       OwnershipScope
	Arena       int
	OwnerNodeID string
	Epoch       uint64
	Version     uint64
	Deleted     bool
}

// Subscription binds a peer to an immutable scope generation; new scopes require explicit baseline/backfill.
type Subscription struct {
	ID         string
	PeerNodeID string
	Generation uint64
	Scopes     []Scope
	Enabled    bool
}

// Cursor is opaque and meaningful only within its subscription generation, not a device timestamp.
type Cursor struct {
	SubscriptionID string `json:"subscription_id"`
	Generation     uint64 `json:"generation"`
	Position       string `json:"position"`
}

// Progress keeps durable reception separate from the contiguous successfully applied watermark.
// A blocked earlier group prevents Applied advancing even if later independent groups apply.
type Progress struct {
	Received         Cursor
	Applied          Cursor
	SnapshotRequired bool
}

// FeedPage never splits a transaction group; Next is acknowledged only after the entire page is durable.
type FeedPage struct {
	Groups           []Group `json:"groups"`
	Next             Cursor  `json:"next"`
	SnapshotRequired bool    `json:"snapshot_required"`
}

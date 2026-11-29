package peersync

import (
	"encoding/json"
	"errors"
	"strconv"
)

const MaxFeedGroups = 32
const MaxFeedBytes = 8 << 20
const MaxPosition uint64 = 9007199254740991

// PositionValue validates the version-one decimal cursor without interpreting it as wall-clock or origin order.
func (c Cursor) PositionValue() (uint64, error) {
	p, err := strconv.ParseUint(c.Position, 10, 64)
	if !validID(c.SubscriptionID) || c.Generation == 0 || c.Generation > MaxPosition || err != nil || p > MaxPosition || strconv.FormatUint(p, 10) != c.Position {
		return 0, errors.New("invalid feed cursor")
	}
	return p, nil
}

// FeedReceipt separately acknowledges durable local reception and contiguous scoring application.
type FeedReceipt struct {
	Received Cursor `json:"received"`
	Applied  Cursor `json:"applied"`
}

// Validate prevents another generation or a future application watermark from being acknowledged.
func (r FeedReceipt) Validate() error {
	received, err := r.Received.PositionValue()
	if err != nil {
		return err
	}
	applied, err := r.Applied.PositionValue()
	if err != nil || r.Received.SubscriptionID != r.Applied.SubscriptionID || r.Received.Generation != r.Applied.Generation || applied > received {
		return errors.New("invalid feed receipt")
	}
	return nil
}

// ValidateAfter requires a contiguous whole-group page within its immutable subscription generation.
func (p FeedPage) ValidateAfter(before Cursor, groups, bytes int) error {
	start, err := before.PositionValue()
	if err != nil {
		return err
	}
	end, err := p.Next.PositionValue()
	if err != nil || p.Next.SubscriptionID != before.SubscriptionID || p.Next.Generation != before.Generation || groups < 1 || groups > MaxFeedGroups || bytes < MaxGroupBytes+4096 || bytes > MaxFeedBytes || len(p.Groups) > groups {
		return errors.New("invalid feed page")
	}
	if p.SnapshotRequired {
		if len(p.Groups) != 0 || end != start {
			return errors.New("invalid snapshot-required page")
		}
	} else if end != start+uint64(len(p.Groups)) {
		return errors.New("noncontiguous feed page")
	}
	seen := map[string]bool{}
	for _, group := range p.Groups {
		if err := group.Validate(); err != nil {
			return err
		}
		key := group.OriginNodeID + "/" + group.ID
		if seen[key] {
			return errors.New("duplicate feed group")
		}
		seen[key] = true
	}
	raw, err := json.Marshal(p)
	if err != nil || len(raw) > bytes {
		return errors.New("oversized feed page")
	}
	return nil
}

// ValidateEventScopes rejects implicit access and arena filtering until a separate filtered-stream protocol exists.
func ValidateEventScopes(scopes []Scope) error {
	if len(scopes) == 0 || len(scopes) > 128 {
		return errors.New("invalid complete-event scopes")
	}
	seen := map[string]bool{}
	for _, scope := range scopes {
		if scope.Validate() != nil || !scope.AllArenas || seen[scope.EventID] {
			return errors.New("invalid complete-event scopes")
		}
		seen[scope.EventID] = true
	}
	return nil
}

// AllowsEvent checks an already validated explicit complete-event subscription.
func AllowsEvent(scopes []Scope, event string) bool {
	for _, scope := range scopes {
		if scope.EventID == event && scope.AllArenas {
			return true
		}
	}
	return false
}

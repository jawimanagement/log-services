package peersync

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
)

const MaxSnapshotBytes = 64 << 20
const MaxSnapshotPageBytes = 1 << 20
const MaxSnapshotPages = 128
const MaxSnapshotItems = 100000

// SnapshotOwner describes a versioned authority partition without granting a new owner through arrival order.
type SnapshotOwner struct {
	Scope   OwnershipScope `json:"scope"`
	NodeID  string         `json:"node_id"`
	Epoch   uint64         `json:"epoch"`
	Version uint64         `json:"version"`
	Deleted bool           `json:"deleted"`
}

// SnapshotItem is one business row/tombstone, original receipt or contiguous stream watermark.
// Accounts are never rows: creator/updater references must already exist at the destination.
type SnapshotItem struct {
	Kind         string                     `json:"kind"`
	EventID      string                     `json:"event_id"`
	Entity       Entity                     `json:"entity"`
	Arena        int                        `json:"arena"`
	Row          map[string]json.RawMessage `json:"row"`
	Owners       []SnapshotOwner            `json:"owners"`
	OriginNodeID string                     `json:"origin_node_id"`
	GroupID      string                     `json:"group_id"`
	Digest       string                     `json:"digest"`
	Sequence     uint64                     `json:"sequence"`
}

// SnapshotManifest binds immutable pages to one recipient, scope generation and replay position.
type SnapshotManifest struct {
	ID           string   `json:"id"`
	SourceNodeID string   `json:"source_node_id"`
	TargetNodeID string   `json:"target_node_id"`
	Cursor       Cursor   `json:"cursor"`
	Scopes       []Scope  `json:"scopes"`
	Origins      []string `json:"origins"`
	Entities     []string `json:"entities"`
	SchemaDigest string   `json:"schema_digest"`
	PageDigests  []string `json:"page_digests"`
	ItemCount    int      `json:"item_count"`
	ByteCount    int      `json:"byte_count"`
	Digest       string   `json:"digest"`
}

// SnapshotPage is durable and independently verifiable, allowing downloads to resume after restart.
type SnapshotPage struct {
	SnapshotID     string         `json:"snapshot_id"`
	Index          int            `json:"index"`
	PreviousDigest string         `json:"previous_digest"`
	Items          []SnapshotItem `json:"items"`
	Digest         string         `json:"digest"`
}

// SnapshotStatus reports build progress without exposing rows before the manifest is complete.
type SnapshotStatus struct {
	ID        string            `json:"id"`
	State     string            `json:"state"`
	Manifest  *SnapshotManifest `json:"manifest"`
	ErrorCode string            `json:"error_code"`
}

// SnapshotReceipt is committed atomically with destination effects before the replay cursor can advance.
type SnapshotReceipt struct {
	SnapshotID string `json:"snapshot_id"`
	Digest     string `json:"digest"`
	Cursor     Cursor `json:"cursor"`
}

// SnapshotRequest is an idempotent request under existing authenticated subscription access.
type SnapshotRequest struct {
	RequestID string `json:"request_id"`
	Cursor    Cursor `json:"cursor"`
}

// snapshotHash uses the fixed Go JSON profile; page rows retain their exact JSON number spelling.
func snapshotHash(value any) (string, error) {
	raw, err := json.Marshal(value)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

// ContentDigest excludes the manifest's own digest and binds the ordered page digests and replay boundary.
func (m SnapshotManifest) ContentDigest() (string, error) { m.Digest = ""; return snapshotHash(m) }

// ContentDigest excludes the page's own digest while retaining its index and preceding digest.
func (p SnapshotPage) ContentDigest() (string, error) { p.Digest = ""; return snapshotHash(p) }

// Validate rejects incomplete, oversized or cross-generation manifests before staging any business effects.
func (m SnapshotManifest) Validate() error {
	if !validID(m.ID) || !validID(m.SourceNodeID) || !validID(m.TargetNodeID) || len(m.SchemaDigest) != 64 || ValidateEventScopes(m.Scopes) != nil || len(m.Origins) > 256 || len(m.Entities) > 32 || len(m.PageDigests) == 0 || len(m.PageDigests) > MaxSnapshotPages || m.ByteCount < 0 || m.ByteCount > MaxSnapshotBytes || m.ItemCount < 0 || m.ItemCount > MaxSnapshotItems {
		return errors.New("invalid snapshot manifest")
	}
	if _, err := m.Cursor.PositionValue(); err != nil {
		return err
	}
	if raw, err := hex.DecodeString(m.SchemaDigest); err != nil || len(raw) != 32 {
		return errors.New("invalid snapshot schema digest")
	}
	seen := map[string]bool{}
	for _, origin := range m.Origins {
		if !validID(origin) || seen[origin] {
			return errors.New("invalid snapshot origins")
		}
		seen[origin] = true
	}
	entities := map[string]bool{}
	for _, kind := range m.Entities {
		if !businessEntity(kind) || entities[kind] {
			return errors.New("invalid snapshot entity")
		}
		entities[kind] = true
	}
	for _, digest := range m.PageDigests {
		if raw, err := hex.DecodeString(digest); err != nil || len(raw) != 32 {
			return errors.New("invalid snapshot page digest")
		}
	}
	digest, err := m.ContentDigest()
	if err != nil || digest != m.Digest {
		return errors.New("snapshot manifest integrity mismatch")
	}
	raw, _ := json.Marshal(m)
	if len(raw) > 65536 {
		return errors.New("snapshot manifest too large")
	}
	return nil
}

// ValidateFor checks page membership, sequencing and content before its durable download marker advances.
func (p SnapshotPage) ValidateFor(m SnapshotManifest, index int) error {
	if index < 0 || index >= len(m.PageDigests) || p.Index != index || p.SnapshotID != m.ID || len(p.Items) > 256 || p.Items == nil {
		return errors.New("invalid snapshot page")
	}
	previous := ""
	if index > 0 {
		previous = m.PageDigests[index-1]
	}
	if p.PreviousDigest != previous {
		return errors.New("snapshot page chain mismatch")
	}
	digest, err := p.ContentDigest()
	if err != nil || digest != p.Digest || digest != m.PageDigests[index] {
		return errors.New("snapshot page integrity mismatch")
	}
	raw, _ := json.Marshal(p)
	if len(raw) > MaxSnapshotPageBytes {
		return errors.New("snapshot page too large")
	}
	for _, item := range p.Items {
		if err := item.Validate(m.Scopes, m.Origins); err != nil {
			return err
		}
	}
	return nil
}

// Validate excludes protected tables, unknown scope owners and unproven receipt/stream identities.
func (i SnapshotItem) Validate(scopes []Scope, origins []string) error {
	if !validID(i.EventID) || !AllowsEvent(scopes, i.EventID) || i.Sequence > MaxVersion {
		return errors.New("snapshot item outside scope")
	}
	allowed := func(id string) bool {
		for _, origin := range origins {
			if origin == id {
				return true
			}
		}
		return false
	}
	switch i.Kind {
	case "row":
		if i.OriginNodeID != "" || i.GroupID != "" || i.Digest != "" || i.Sequence != 0 {
			return errors.New("unexpected snapshot row proof")
		}
		if !businessEntity(i.Entity.Kind) || !validID(i.Entity.ID) || i.Arena < 0 || len(i.Owners) == 0 || len(i.Owners) > 2 {
			return errors.New("invalid snapshot row")
		}
		seen := map[OwnershipScope]bool{}
		deleted := true
		for _, owner := range i.Owners {
			if (owner.Scope != Planning && owner.Scope != Execution) || seen[owner.Scope] || !allowed(owner.NodeID) || owner.Epoch == 0 || owner.Epoch > MaxVersion || owner.Version > MaxVersion || (owner.Scope == Execution && i.Arena == 0) {
				return errors.New("invalid snapshot ownership")
			}
			seen[owner.Scope] = true
			deleted = deleted && owner.Deleted
		}
		if deleted != (i.Row == nil) {
			return errors.New("incomplete snapshot tombstone")
		}
		if i.Row != nil {
			var id string
			if json.Unmarshal(i.Row["id"], &id) != nil || id != i.Entity.ID {
				return errors.New("snapshot row identity mismatch")
			}
		}
	case "receipt":
		if i.Row != nil || len(i.Owners) > 0 || i.Entity != (Entity{}) || i.Arena != 0 {
			return errors.New("unexpected receipt business fields")
		}
		if !allowed(i.OriginNodeID) || !validID(i.GroupID) || len(i.Digest) != 64 || i.Sequence == 0 {
			return errors.New("invalid snapshot receipt")
		}
		if raw, err := hex.DecodeString(i.Digest); err != nil || len(raw) != 32 {
			return errors.New("invalid snapshot receipt digest")
		}
	case "stream":
		if i.Row != nil || len(i.Owners) > 0 || i.Entity != (Entity{}) || i.Arena != 0 || i.GroupID != "" || i.Digest != "" {
			return errors.New("unexpected stream business fields")
		}
		if !allowed(i.OriginNodeID) {
			return errors.New("invalid snapshot stream")
		}
	default:
		return errors.New("unknown snapshot item")
	}
	return nil
}

// SnapshotEntityAllowed exposes the same business allowlist to exporters before any dynamic table read.
func SnapshotEntityAllowed(kind string) bool { return businessEntity(kind) }

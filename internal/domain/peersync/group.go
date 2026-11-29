package peersync

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
)

const (
	ProtocolVersion = 1
	MaxChanges      = 4096
	MaxGroupBytes   = 4 << 20
	// MaxVersion stays within the exact integer range of JavaScript clients.
	MaxVersion uint64 = 1<<53 - 1
)

// OwnershipScope permits independent planning and execution versions on one physical record.
type OwnershipScope string

const (
	Planning  OwnershipScope = "planning"
	Execution OwnershipScope = "execution"
)

// Operation describes an allowlisted field patch or a versioned tombstone.
type Operation string

const (
	Patch  Operation = "patch"
	Delete Operation = "delete"
)

// Entity identifies a business record, never an arbitrary SQL schema/table/column expression.
type Entity struct {
	Kind string `json:"kind"`
	ID   string `json:"id"`
}

// Version binds a mutation to its owner, fencing epoch and immediately preceding scope version.
type Version struct {
	OwnerNodeID string `json:"owner_node_id"`
	Epoch       uint64 `json:"epoch"`
	Expected    uint64 `json:"expected"`
	Result      uint64 `json:"result"`
}

// Change is coalesced to one mutation per entity/ownership scope within a transaction group.
// Delete has no fields and retains Version as a tombstone; null patch values explicitly clear fields.
type Change struct {
	ID           string                     `json:"id"`
	Entity       Entity                     `json:"entity"`
	Arena        int                        `json:"arena"`
	Scope        OwnershipScope             `json:"scope"`
	Version      Version                    `json:"version"`
	Operation    Operation                  `json:"operation"`
	Fields       map[string]json.RawMessage `json:"fields"`
	Dependencies []string                   `json:"dependencies"`
}

// Group is an immutable, single-event origin transaction. Sequence is per origin/event stream.
// OriginTransactionID is opaque provenance; ID is the stable replay/deduplication identity.
// Digest is lowercase SHA-256 over CanonicalBytes, excluding Digest itself and hop metadata.
type Group struct {
	ProtocolVersion     int      `json:"protocol_version"`
	PayloadVersion      int      `json:"payload_version"`
	ID                  string   `json:"id"`
	OriginNodeID        string   `json:"origin_node_id"`
	OriginTransactionID string   `json:"origin_transaction_id"`
	EventID             string   `json:"event_id"`
	Sequence            uint64   `json:"sequence"`
	Changes             []Change `json:"changes"`
	Digest              string   `json:"digest"`
}

// Validate checks structural invariants and integrity, not sender authorization or field ownership.
func (g Group) Validate() error {
	if err := g.validateContent(); err != nil {
		return err
	}
	digest, err := g.ContentDigest()
	if err != nil {
		return err
	}
	if g.Digest != digest {
		return errors.New("group integrity mismatch")
	}
	return nil
}

// validateContent rejects unsupported versions, unsafe payloads and ambiguous group membership.
func (g Group) validateContent() error {
	if g.ProtocolVersion != ProtocolVersion || g.PayloadVersion != 1 {
		return errors.New("unsupported synchronization version")
	}
	if !validID(g.ID) || !validID(g.OriginNodeID) || !validID(g.EventID) || len(g.OriginTransactionID) == 0 || len(g.OriginTransactionID) > 128 || g.Sequence == 0 || g.Sequence > MaxVersion {
		return errors.New("invalid group identity or sequence")
	}
	if len(g.Changes) == 0 || len(g.Changes) > MaxChanges {
		return errors.New("invalid change count")
	}
	ids, records := map[string]bool{}, map[string]bool{}
	fieldsByRecord := map[string]map[string]bool{}
	for _, c := range g.Changes {
		key := c.Entity.Kind + "/" + c.Entity.ID + "/" + string(c.Scope)
		if !validID(c.ID) || ids[c.ID] || records[key] || !businessEntity(c.Entity.Kind) || !validID(c.Entity.ID) {
			return errors.New("invalid or duplicate change/entity")
		}
		ids[c.ID], records[key] = true, true
		if c.Arena < 0 || int64(c.Arena) > math.MaxInt32 || (c.Scope != Planning && c.Scope != Execution) {
			return errors.New("invalid ownership scope or arena")
		}
		v := c.Version
		if v.OwnerNodeID != g.OriginNodeID || !validID(v.OwnerNodeID) || v.Epoch == 0 || v.Epoch > MaxVersion || v.Expected >= MaxVersion || v.Result != v.Expected+1 {
			return errors.New("invalid owner, epoch or version progression")
		}
		if (c.Operation == Patch && len(c.Fields) == 0) || (c.Operation == Delete && len(c.Fields) != 0) || (c.Operation != Patch && c.Operation != Delete) {
			return errors.New("invalid patch or tombstone")
		}
		for field, value := range c.Fields {
			recordKey := c.Entity.Kind + "/" + c.Entity.ID
			if fieldsByRecord[recordKey] == nil {
				fieldsByRecord[recordKey] = map[string]bool{}
			}
			if fieldsByRecord[recordKey][field] {
				return errors.New("overlapping field patches across ownership scopes")
			}
			fieldsByRecord[recordKey][field] = true
			if !validField(field) {
				return errors.New("invalid or protected field")
			}
			if _, err := canonicalValue(value); err != nil {
				return fmt.Errorf("invalid patch JSON: %w", err)
			}
		}
	}
	// Internal prerequisites must precede their dependent. External prerequisites use record versions at apply time.
	seen := map[string]bool{}
	for _, c := range g.Changes {
		deps := map[string]bool{}
		for _, id := range c.Dependencies {
			if !seen[id] || deps[id] {
				return errors.New("dependencies must reference distinct earlier changes")
			}
			deps[id] = true
		}
		seen[c.ID] = true
	}
	return nil
}

// businessEntity excludes accounts, audit tables and service infrastructure from replication.
func businessEntity(kind string) bool {
	switch kind {
	case "athletes", "category", "age_group", "weight_class", "weight", "events", "contingent", "participant", "participant_team", "draw", "match_schedule", "match_schedule_calls", "weight_verification", "weight_verification_calls", "scores", "final_score", "winner":
		return true
	}
	return false
}

// validField restricts top-level patch names; the entity-specific field allowlist is an apply-handler responsibility.
func validField(field string) bool {
	if len(field) == 0 || len(field) > 63 || field == "id" || field == "password" || field == "processed" {
		return false
	}
	for i, c := range field {
		if (c < 'a' || c > 'z') && c != '_' && (i == 0 || c < '0' || c > '9') {
			return false
		}
	}
	return true
}

package peerwire

import (
	"encoding/json"
	"errors"

	domain "github.com/jawimanagement/log-services/internal/domain/peersync"
)

// DecodeSnapshotRequest admits exactly one idempotent job and a canonical generation-bound cursor.
func DecodeSnapshotRequest(data []byte) (domain.SnapshotRequest, error) {
	var value domain.SnapshotRequest
	object, err := Object(data, []string{"request_id", "cursor"}, 4096)
	if err != nil {
		return value, err
	}
	if err := json.Unmarshal(data, &value); err != nil {
		return value, err
	}
	value.Cursor, err = DecodeCursor(object["cursor"])
	return value, err
}

// DecodeSnapshotReceipt rejects unknown or ambiguous receipt fields before cursor mutation.
func DecodeSnapshotReceipt(data []byte) (domain.SnapshotReceipt, error) {
	var value domain.SnapshotReceipt
	object, err := Object(data, []string{"snapshot_id", "digest", "cursor"}, 4096)
	if err != nil {
		return value, err
	}
	if err := json.Unmarshal(data, &value); err != nil {
		return value, err
	}
	value.Cursor, err = DecodeCursor(object["cursor"])
	return value, err
}

// DecodeSnapshotStatus validates the manifest and its nested protocol envelopes before download admission.
func DecodeSnapshotStatus(data []byte) (domain.SnapshotStatus, error) {
	var value domain.SnapshotStatus
	object, err := Object(data, []string{"id", "state", "manifest", "error_code"}, 65536)
	if err != nil {
		return value, err
	}
	if err := json.Unmarshal(data, &value); err != nil {
		return value, err
	}
	if value.Manifest != nil {
		m, err := Object(object["manifest"], []string{"id", "source_node_id", "target_node_id", "cursor", "scopes", "origins", "entities", "schema_digest", "page_digests", "item_count", "byte_count", "digest"}, 65536)
		if err != nil {
			return value, err
		}
		if _, err := DecodeCursor(m["cursor"]); err != nil {
			return value, err
		}
		var scopes []json.RawMessage
		if err := json.Unmarshal(m["scopes"], &scopes); err != nil {
			return value, err
		}
		for _, raw := range scopes {
			var scope map[string]json.RawMessage
			if json.Unmarshal(raw, &scope) != nil || len(scope) != 3 {
				return value, errors.New("invalid snapshot scope fields")
			}
			for _, key := range []string{"event_id", "all_arenas", "arenas"} {
				if _, ok := scope[key]; !ok {
					return value, errors.New("invalid snapshot scope fields")
				}
			}
		}
		if err := value.Manifest.Validate(); err != nil {
			return value, err
		}
	}
	return value, nil
}

// DecodeSnapshotPage requires exact names at every protocol level while permitting arbitrary business JSON values.
func DecodeSnapshotPage(data []byte) (domain.SnapshotPage, error) {
	var value domain.SnapshotPage
	object, err := Object(data, []string{"snapshot_id", "index", "previous_digest", "items", "digest"}, domain.MaxSnapshotPageBytes)
	if err != nil {
		return value, err
	}
	var items []json.RawMessage
	if json.Unmarshal(object["items"], &items) != nil || items == nil || len(items) > 256 {
		return value, errors.New("invalid snapshot items")
	}
	for _, raw := range items {
		item, err := exactObject(raw, []string{"kind", "event_id", "entity", "arena", "row", "owners", "origin_node_id", "group_id", "digest", "sequence"})
		if err != nil {
			return value, err
		}
		if _, err := exactObject(item["entity"], []string{"kind", "id"}); err != nil {
			return value, err
		}
		var owners []json.RawMessage
		if err := json.Unmarshal(item["owners"], &owners); err != nil {
			return value, err
		}
		for _, owner := range owners {
			if _, err := exactObject(owner, []string{"scope", "node_id", "epoch", "version", "deleted"}); err != nil {
				return value, err
			}
		}
	}
	err = json.Unmarshal(data, &value)
	return value, err
}

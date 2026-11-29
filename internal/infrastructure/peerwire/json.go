// Package peerwire shares strict JSON decoding across peer HTTP boundaries without depending on HTTP or SQL.
package peerwire

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"unicode/utf8"

	domain "github.com/jawimanagement/log-services/internal/domain/peersync"
)

// Object validates the entire JSON tree before exposing a required, case-sensitive envelope.
func Object(data []byte, keys []string, maximum int) (map[string]json.RawMessage, error) {
	if len(data) > maximum || !utf8.Valid(data) {
		return nil, errors.New("invalid JSON body")
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	if err := uniqueValue(decoder, 0); err != nil {
		return nil, err
	}
	if _, err := decoder.Token(); err != io.EOF {
		return nil, errors.New("trailing JSON")
	}
	return exactObject(data, keys)
}

// ObjectWithNullable validates like Object but also permits null for the named keys. Management commands use
// it for explicitly optional values; every key must still be present exactly once.
func ObjectWithNullable(data []byte, keys, nullable []string, maximum int) (map[string]json.RawMessage, error) {
	if len(data) > maximum || !utf8.Valid(data) {
		return nil, errors.New("invalid JSON body")
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	if err := uniqueValue(decoder, 0); err != nil {
		return nil, err
	}
	if _, err := decoder.Token(); err != io.EOF {
		return nil, errors.New("trailing JSON")
	}
	return exactObject(data, keys, nullable...)
}

// DecodeCursor requires every version-one cursor field and canonical position/generation values.
func DecodeCursor(data []byte) (domain.Cursor, error) {
	var cursor domain.Cursor
	if _, err := Object(data, []string{"subscription_id", "generation", "position"}, 1024); err != nil {
		return cursor, err
	}
	if err := json.Unmarshal(data, &cursor); err != nil {
		return cursor, err
	}
	_, err := cursor.PositionValue()
	return cursor, err
}

// DecodeReceipt validates separate received/applied watermarks before any storage mutation.
func DecodeReceipt(data []byte) (domain.FeedReceipt, error) {
	var receipt domain.FeedReceipt
	object, err := Object(data, []string{"received", "applied"}, 4096)
	if err != nil {
		return receipt, err
	}
	receipt.Received, err = DecodeCursor(object["received"])
	if err != nil {
		return receipt, err
	}
	receipt.Applied, err = DecodeCursor(object["applied"])
	if err != nil {
		return receipt, err
	}
	return receipt, receipt.Validate()
}

// DecodePage preserves full original groups and rejects ambiguous envelopes before cursor advancement.
func DecodePage(data []byte) (domain.FeedPage, error) {
	var page domain.FeedPage
	object, err := Object(data, []string{"groups", "next", "snapshot_required"}, domain.MaxFeedBytes)
	if err != nil {
		return page, err
	}
	var groups []json.RawMessage
	if err := json.Unmarshal(object["groups"], &groups); err != nil || groups == nil || len(groups) > domain.MaxFeedGroups {
		return page, errors.New("invalid groups")
	}
	page.Groups = make([]domain.Group, 0, len(groups))
	for _, raw := range groups {
		group, err := DecodeGroup(raw)
		if err != nil {
			return page, err
		}
		page.Groups = append(page.Groups, group)
	}
	page.Next, err = DecodeCursor(object["next"])
	if err != nil {
		return page, err
	}
	if err := json.Unmarshal(object["snapshot_required"], &page.SnapshotRequired); err != nil {
		return page, err
	}
	return page, nil
}

// DecodeGroup requires exact case-sensitive envelope fields and rejects duplicate names at every depth.
func DecodeGroup(data []byte) (domain.Group, error) {
	var group domain.Group
	if !utf8.Valid(data) {
		return group, errors.New("invalid UTF-8")
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	if err := uniqueValue(decoder, 0); err != nil {
		return group, err
	}
	if _, err := decoder.Token(); err != io.EOF {
		return group, errors.New("trailing JSON")
	}
	root, err := exactObject(data, []string{"protocol_version", "payload_version", "id", "origin_node_id", "origin_transaction_id", "event_id", "sequence", "changes", "digest"})
	if err != nil {
		return group, err
	}
	var changes []json.RawMessage
	if err := json.Unmarshal(root["changes"], &changes); err != nil || len(changes) == 0 || len(changes) > domain.MaxChanges {
		return group, errors.New("invalid changes")
	}
	for _, raw := range changes {
		change, err := exactObject(raw, []string{"id", "entity", "arena", "scope", "version", "operation", "fields", "dependencies"})
		if err != nil {
			return group, err
		}
		if _, err := exactObject(change["entity"], []string{"kind", "id"}); err != nil {
			return group, err
		}
		if _, err := exactObject(change["version"], []string{"owner_node_id", "epoch", "expected", "result"}); err != nil {
			return group, err
		}
	}
	decoder = json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&group); err != nil {
		return group, err
	}
	return group, nil
}

// exactObject prevents encoding/json's case-insensitive struct matching and omitted protocol fields.
func exactObject(raw []byte, keys []string, nullable ...string) (map[string]json.RawMessage, error) {
	var object map[string]json.RawMessage
	if err := json.Unmarshal(raw, &object); err != nil || object == nil || len(object) != len(keys) {
		return nil, errors.New("unexpected protocol fields")
	}
	for _, key := range keys {
		allowed := key == "fields" || key == "dependencies" || key == "manifest" || key == "row" || key == "owners"
		for _, name := range nullable {
			allowed = allowed || name == key
		}
		if value, ok := object[key]; !ok || (bytes.Equal(bytes.TrimSpace(value), []byte("null")) && !allowed) {
			return nil, errors.New("missing or null protocol field")
		}
	}
	return object, nil
}

// uniqueValue bounds nesting and rejects duplicate keys before any lossy typed decoding occurs.
func uniqueValue(decoder *json.Decoder, depth int) error {
	if depth > 40 {
		return errors.New("JSON too deep")
	}
	token, err := decoder.Token()
	if err != nil {
		return err
	}
	delimiter, ok := token.(json.Delim)
	if !ok {
		return nil
	}
	switch delimiter {
	case '{':
		seen := map[string]bool{}
		for decoder.More() {
			key, err := decoder.Token()
			if err != nil {
				return err
			}
			name, ok := key.(string)
			if !ok || seen[name] {
				return errors.New("duplicate JSON field")
			}
			seen[name] = true
			if err := uniqueValue(decoder, depth+1); err != nil {
				return err
			}
		}
		end, err := decoder.Token()
		if err != nil || end != json.Delim('}') {
			return errors.New("invalid object")
		}
	case '[':
		for decoder.More() {
			if err := uniqueValue(decoder, depth+1); err != nil {
				return err
			}
		}
		end, err := decoder.Token()
		if err != nil || end != json.Delim(']') {
			return errors.New("invalid array")
		}
	default:
		return errors.New("invalid delimiter")
	}
	return nil
}

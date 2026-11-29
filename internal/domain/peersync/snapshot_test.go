package peersync

import (
	"encoding/json"
	"strings"
	"testing"
)

// snapshotFixture constructs a deterministic protocol artifact without depending on storage or clocks.
func snapshotFixture(t *testing.T) (SnapshotManifest, SnapshotPage) {
	t.Helper()
	id := "01M80TQZZWD6H6T8Q3KF7XHY32"
	event := "01M80TQZZWD6H6T8Q3KF7XHY33"
	node := "01M80TQZZWD6H6T8Q3KF7XHY36"
	page := SnapshotPage{SnapshotID: id, Items: []SnapshotItem{{Kind: "row", EventID: event, Entity: Entity{Kind: "events", ID: event}, Row: map[string]json.RawMessage{"id": json.RawMessage(`"` + event + `"`), "name": json.RawMessage(`"Test"`)}, Owners: []SnapshotOwner{{Scope: Planning, NodeID: node, Epoch: 1}}}}}
	page.Digest, _ = page.ContentDigest()
	raw, _ := json.Marshal(page)
	m := SnapshotManifest{ID: id, SourceNodeID: node, TargetNodeID: id, Cursor: Cursor{SubscriptionID: id, Generation: 1, Position: "0"}, Scopes: []Scope{{EventID: event, AllArenas: true}}, Origins: []string{node}, Entities: []string{"events"}, SchemaDigest: strings.Repeat("a", 64), PageDigests: []string{page.Digest}, ItemCount: 1, ByteCount: len(raw)}
	m.Digest, _ = m.ContentDigest()
	return m, page
}

// TestSnapshotIntegrityAndScope protects page chains, entity allowlists and retained tombstone semantics.
func TestSnapshotIntegrityAndScope(t *testing.T) {
	m, page := snapshotFixture(t)
	if m.Validate() != nil || page.ValidateFor(m, 0) != nil {
		t.Fatal("valid artifact rejected")
	}
	page.Items[0].Row["name"] = json.RawMessage(`"Changed"`)
	if page.ValidateFor(m, 0) == nil {
		t.Fatal("tampering accepted")
	}
	m, page = snapshotFixture(t)
	page.PreviousDigest = strings.Repeat("a", 64)
	if page.ValidateFor(m, 0) == nil {
		t.Fatal("invalid first page chain accepted")
	}
	m, page = snapshotFixture(t)
	item := page.Items[0]
	item.Owners[0].Deleted = true
	if item.Validate(m.Scopes, m.Origins) == nil {
		t.Fatal("live tombstone accepted")
	}
	item.Row = nil
	if err := item.Validate(m.Scopes, m.Origins); err != nil {
		t.Fatal(err)
	}
	m.Entities = []string{"users"}
	m.Digest, _ = m.ContentDigest()
	if m.Validate() == nil {
		t.Fatal("account export accepted")
	}
	m, page = snapshotFixture(t)
	item = page.Items[0]
	item.EventID = m.ID
	if item.Validate(m.Scopes, m.Origins) == nil {
		t.Fatal("out of scope row accepted")
	}
	item = page.Items[0]
	item.Owners[0].Epoch = 0
	if item.Validate(m.Scopes, m.Origins) == nil {
		t.Fatal("unfenced ownership accepted")
	}
}

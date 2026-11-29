package peersync

import (
	"encoding/json"
	"errors"
	"testing"
)

// TestAuthorityUsesIndependentScopeVersions rejects stale ownership without comparing unrelated planning versions.
func TestAuthorityUsesIndependentScopeVersions(t *testing.T) {
	c := fixtureGroup().Changes[0]
	o := Ownership{EventID: testEvent, Entity: c.Entity, Scope: Execution, Arena: 1, OwnerNodeID: testNode, Epoch: 1, Version: 0}
	if err := o.Authorize(testEvent, testNode, c); err != nil {
		t.Fatal(err)
	}
	o.Epoch = 2
	if !errors.Is(o.Authorize(testEvent, testNode, c), ErrAuthority) {
		t.Fatal("stale epoch accepted")
	}
	o.Epoch = 1
	o.Version = 1
	if !errors.Is(o.Authorize(testEvent, testNode, c), ErrStaleVersion) {
		t.Fatal("stale version accepted")
	}
	o.Version = 0
	o.Deleted = true
	if !errors.Is(o.Authorize(testEvent, testNode, c), ErrTombstone) {
		t.Fatal("tombstone resurrected")
	}
	o.Deleted = false
	c.Fields["schedule_number"] = json.RawMessage(`20`)
	if !errors.Is(o.Authorize(testEvent, testNode, c), ErrAuthority) {
		t.Fatal("execution owner overwrote planning number")
	}
}

// TestGroupRejectsSharedFieldOverlap prevents scope ordering from deciding the value of one shared field.
func TestGroupRejectsSharedFieldOverlap(t *testing.T) {
	g := fixtureGroup()
	g.Changes[0].Fields = map[string]json.RawMessage{"updated_at": json.RawMessage(`1`)}
	c := g.Changes[0]
	c.ID = testNode
	c.Scope = Planning
	g.Changes = append(g.Changes, c)
	if _, err := g.ContentDigest(); err == nil {
		t.Fatal("overlapping ownership patches accepted")
	}
}

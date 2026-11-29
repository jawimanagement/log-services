package peersync

import (
	"encoding/json"
	"strings"
	"testing"
)

const testNode = "01M80TQZZWD6H6T8Q3KF7XHY39"
const testEvent = "01M80TQZZWD6H6T8Q3KF7XHY30"
const testChange = "01M80TQZZWD6H6T8Q3KF7XHY31"

// fixtureGroup builds a valid match execution patch with a stable origin identity.
func fixtureGroup() Group {
	return Group{ProtocolVersion: 1, PayloadVersion: 1, ID: testEvent, OriginNodeID: testNode,
		OriginTransactionID: "pg:1234", EventID: testEvent, Sequence: 1,
		Changes: []Change{{ID: testChange, Entity: Entity{Kind: "match_schedule", ID: testChange},
			Arena: 1, Scope: Execution, Version: Version{OwnerNodeID: testNode, Epoch: 1, Expected: 0, Result: 1},
			Operation: Patch, Fields: map[string]json.RawMessage{"status": json.RawMessage(`"running"`)}}}}
}

// TestProtocolGoldenDigest pins the documented v1 example so encoding changes cannot silently alter identity.
func TestProtocolGoldenDigest(t *testing.T) {
	digest, err := fixtureGroup().ContentDigest()
	if err != nil {
		t.Fatal(err)
	}
	const expected = "79358bfc5c98752cdf7d4d5f5b0c6e488ab2da0775c9e61a0fa5eb261d1ed6ae"
	if digest != expected {
		t.Fatalf("protocol encoding changed: got %s, want %s", digest, expected)
	}
}

// TestGroupIntegrity proves retries normalize object order but reject altered content and ambiguous JSON.
func TestGroupIntegrity(t *testing.T) {
	g := fixtureGroup()
	g.Changes[0].Fields["properties"] = json.RawMessage(`{"b":2,"a":1}`)
	digest, err := g.ContentDigest()
	if err != nil {
		t.Fatal(err)
	}
	g.Digest = digest
	if err := g.Validate(); err != nil {
		t.Fatal(err)
	}
	g.Changes[0].Fields["properties"] = json.RawMessage(`{ "a": 1, "b": 2 }`)
	if err := g.Validate(); err != nil {
		t.Fatalf("equivalent JSON rejected: %v", err)
	}
	g.Changes[0].Fields["status"] = json.RawMessage(`"finished"`)
	if err := g.Validate(); err == nil {
		t.Fatal("changed content accepted under original digest")
	}
	g.Changes[0].Fields["properties"] = json.RawMessage(`{"nested":{"a":1,"a":2}}`)
	if _, err := g.ContentDigest(); err == nil {
		t.Fatal("duplicate nested JSON key accepted")
	}
}

// TestGroupValidation exercises protocol boundaries that must fail before any partial group acceptance.
func TestGroupValidation(t *testing.T) {
	cases := map[string]func(*Group){
		"unsupported protocol":   func(g *Group) { g.ProtocolVersion = 2 },
		"unsupported payload":    func(g *Group) { g.PayloadVersion = 2 },
		"missing transaction":    func(g *Group) { g.OriginTransactionID = "" },
		"invalid ULID":           func(g *Group) { g.ID = "ZZZZZZZZZZZZZZZZZZZZZZZZZZ" },
		"zero sequence":          func(g *Group) { g.Sequence = 0 },
		"unsafe sequence":        func(g *Group) { g.Sequence = MaxVersion + 1 },
		"negative arena":         func(g *Group) { g.Changes[0].Arena = -1 },
		"version jump":           func(g *Group) { g.Changes[0].Version.Result = 3 },
		"wrong owner":            func(g *Group) { g.Changes[0].Version.OwnerNodeID = testEvent },
		"missing fence":          func(g *Group) { g.Changes[0].Version.Epoch = 0 },
		"accounts":               func(g *Group) { g.Changes[0].Entity.Kind = "users" },
		"password":               func(g *Group) { g.Changes[0].Fields["password"] = json.RawMessage(`"secret"`) },
		"field path":             func(g *Group) { g.Changes[0].Fields["properties.status"] = json.RawMessage(`null`) },
		"unknown operation":      func(g *Group) { g.Changes[0].Operation = "upsert" },
		"delete with data":       func(g *Group) { g.Changes[0].Operation = Delete },
		"empty patch":            func(g *Group) { g.Changes[0].Fields = nil },
		"missing changes":        func(g *Group) { g.Changes = nil },
		"duplicate change":       func(g *Group) { g.Changes = append(g.Changes, g.Changes[0]) },
		"duplicate record scope": func(g *Group) { c := g.Changes[0]; c.ID = testNode; g.Changes = append(g.Changes, c) },
		"self dependency":        func(g *Group) { g.Changes[0].Dependencies = []string{testChange} },
		"missing dependency":     func(g *Group) { g.Changes[0].Dependencies = []string{testNode} },
		"deep JSON": func(g *Group) {
			g.Changes[0].Fields["properties"] = json.RawMessage(strings.Repeat("[", 34) + "0" + strings.Repeat("]", 34))
		},
		"oversized group": func(g *Group) {
			g.Changes[0].Fields["properties"] = json.RawMessage(`"` + strings.Repeat("a", MaxGroupBytes) + `"`)
		},
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			g := fixtureGroup()
			mutate(&g)
			if _, err := g.ContentDigest(); err == nil {
				t.Fatal("invalid group accepted")
			}
		})
	}
}

// TestGroupDependenciesAndTombstones verifies ordered prerequisites and explicit null/delete semantics.
func TestGroupDependenciesAndTombstones(t *testing.T) {
	g := fixtureGroup()
	c := g.Changes[0]
	c.ID, c.Entity.ID = testNode, testNode
	c.Dependencies = []string{testChange}
	c.Operation, c.Fields = Delete, nil
	g.Changes = append(g.Changes, c)
	g.Changes[0].Fields["winner"] = json.RawMessage(`null`)
	digest, err := g.ContentDigest()
	if err != nil {
		t.Fatal(err)
	}
	g.Digest = digest
	if err := g.Validate(); err != nil {
		t.Fatal(err)
	}
	g.Changes[1].Dependencies = append(g.Changes[1].Dependencies, testChange)
	if _, err := g.ContentDigest(); err == nil {
		t.Fatal("duplicate prerequisite accepted")
	}
}

// TestScopeAndCapabilities verifies event isolation, explicit wildcards and combined deployment roles.
func TestScopeAndCapabilities(t *testing.T) {
	n := Node{ID: testNode, Name: "Arena 5 / Centralized 2", Capabilities: []Capability{Arena, Centralized}}
	if err := n.Validate(); err != nil {
		t.Fatal(err)
	}
	n.Capabilities = append(n.Capabilities, Arena)
	if n.Validate() == nil {
		t.Fatal("duplicate role accepted")
	}
	s := Scope{EventID: testEvent, Arenas: []int{1, 4}}
	if !s.Allows(testEvent, 4) || s.Allows(testNode, 4) || s.Allows(testEvent, 2) || s.Allows(testEvent, 0) {
		t.Fatal("arena scope escaped")
	}
	s.AllArenas = true
	if s.Validate() == nil {
		t.Fatal("ambiguous wildcard accepted")
	}
	s.Arenas = nil
	if !s.Allows(testEvent, 0) {
		t.Fatal("event-wide planning denied")
	}
	s.AllArenas = false
	if s.Validate() == nil || s.Allows(testEvent, 1) {
		t.Fatal("empty scope became wildcard")
	}
}

// TestProgressTransitions proves durable receipt alone cannot release forwarding or imply application.
func TestProgressTransitions(t *testing.T) {
	if Received.CanTransitionTo(Applied) || Applied.CanTransitionTo(Applying) {
		t.Fatal("application boundary bypassed")
	}
	if !Received.CanTransitionTo(Applying) || !Applying.CanTransitionTo(Conflict) || !Conflict.CanTransitionTo(Applying) {
		t.Fatal("recovery path missing")
	}
	if ForwardBlocked.CanTransitionTo(ForwardQueued, false) || !ForwardBlocked.CanTransitionTo(ForwardQueued, true) {
		t.Fatal("forwarding application gate broken")
	}
	if !ForwardQueued.CanTransitionTo(ForwardRevoked, false) || ForwardRevoked.CanTransitionTo(ForwardSending, true) {
		t.Fatal("revocation boundary broken")
	}
	if !ForwardSending.CanTransitionTo(ForwardDelivered, true) || ForwardDelivered.CanTransitionTo(ForwardSending, true) {
		t.Fatal("delivery receipt boundary broken")
	}
}

// TestAcknowledgmentBinding prevents a successful response for another group from completing delivery.
func TestAcknowledgmentBinding(t *testing.T) {
	g := fixtureGroup()
	digest, err := g.ContentDigest()
	if err != nil {
		t.Fatal(err)
	}
	g.Digest = digest
	a := Acknowledgment{OriginNodeID: g.OriginNodeID, GroupID: g.ID, Digest: digest, State: Conflict}
	if err := a.ValidateFor(g); err != nil {
		t.Fatal(err)
	}
	a.GroupID = testNode
	if a.ValidateFor(g) == nil {
		t.Fatal("unrelated group acknowledged")
	}
	a.GroupID, a.Digest = g.ID, strings.Repeat("0", 64)
	if a.ValidateFor(g) == nil {
		t.Fatal("unrelated content acknowledged")
	}
	a.Digest, a.State = digest, "delivered"
	if a.ValidateFor(g) == nil {
		t.Fatal("sender delivery state confused with receiver application state")
	}
}

// TestUndelegatedArenaExecution accepts arena-0 execution, which belongs to the event planning owner.
func TestUndelegatedArenaExecution(t *testing.T) {
	g := fixtureGroup()
	g.Changes[0].Arena = 0
	if g.Changes[0].Scope != Execution {
		t.Skip("fixture no longer uses an execution change")
	}
	digest, err := g.ContentDigest()
	if err != nil {
		t.Fatal(err)
	}
	g.Digest = digest
	if err := g.Validate(); err != nil {
		t.Fatalf("unassigned-arena execution rejected: %v", err)
	}
}

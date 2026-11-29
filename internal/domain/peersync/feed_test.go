package peersync

import "testing"

// TestFeedCursorAndReceiptBounds rejects ambiguous positions and cross-generation/application cursor advancement.
func TestFeedCursorAndReceiptBounds(t *testing.T) {
	for _, position := range []string{"", "-1", "01", "1.0", "9007199254740992"} {
		if _, err := (Cursor{SubscriptionID: testEvent, Generation: 1, Position: position}).PositionValue(); err == nil {
			t.Fatalf("invalid cursor accepted: %s", position)
		}
	}
	receipt := FeedReceipt{Received: Cursor{SubscriptionID: testEvent, Generation: 1, Position: "1"}, Applied: Cursor{SubscriptionID: testEvent, Generation: 1, Position: "0"}}
	if err := receipt.Validate(); err != nil {
		t.Fatal(err)
	}
	receipt.Applied.Position = "2"
	if receipt.Validate() == nil {
		t.Fatal("application passed reception")
	}
	receipt.Applied.Position = "0"
	receipt.Applied.Generation = 2
	if receipt.Validate() == nil {
		t.Fatal("application changed cursor generation")
	}
}

// TestFeedPageContinuityAndCompleteEventScopes verifies whole-group positioning and the explicitly approved sharing scope.
func TestFeedPageContinuityAndCompleteEventScopes(t *testing.T) {
	group := fixtureGroup()
	group.Digest, _ = group.ContentDigest()
	before := Cursor{SubscriptionID: testEvent, Generation: 1, Position: "0"}
	page := FeedPage{Groups: []Group{group}, Next: Cursor{SubscriptionID: testEvent, Generation: 1, Position: "1"}}
	if err := page.ValidateAfter(before, MaxFeedGroups, MaxFeedBytes); err != nil {
		t.Fatal(err)
	}
	page.Next.Position = "2"
	if page.ValidateAfter(before, MaxFeedGroups, MaxFeedBytes) == nil {
		t.Fatal("feed silently skipped a position")
	}
	page.Next.Position = "1"
	page.SnapshotRequired = true
	if page.ValidateAfter(before, MaxFeedGroups, MaxFeedBytes) == nil {
		t.Fatal("snapshot response contained business groups")
	}
	if ValidateEventScopes([]Scope{{EventID: testEvent, AllArenas: true}}) != nil {
		t.Fatal("explicit event scope rejected")
	}
	if ValidateEventScopes([]Scope{{EventID: testEvent, Arenas: []int{1}}}) == nil {
		t.Fatal("arena-filtered feed allowed without ordering proof")
	}
}

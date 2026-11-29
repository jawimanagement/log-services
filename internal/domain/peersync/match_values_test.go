package peersync

import (
	"encoding/json"
	"testing"
)

// TestRelatedScopeUsesTheReferencedMatch rejects valid IDs that belong to another arena or another team.
func TestRelatedScopeUsesTheReferencedMatch(t *testing.T) {
	row := map[string]json.RawMessage{"participant_team_id": json.RawMessage(`"team-a"`), "call_count": json.RawMessage(`1`)}
	parents := RelationValues{"match_schedule_id": {"events_id": json.RawMessage(`"event"`), "arena": json.RawMessage(`1`), "red_corner": json.RawMessage(`"team-a"`), "blue_corner": json.RawMessage(`null`)}}
	if err := ValidateRelations("match_schedule_calls", "event", 1, true, row, parents); err != nil {
		t.Fatal(err)
	}
	if err := ValidateRelations("match_schedule_calls", "event", 2, true, row, parents); err == nil {
		t.Fatal("another arena's match was scored")
	}
	row["participant_team_id"] = json.RawMessage(`"another-team"`)
	if err := ValidateRelations("scores", "event", 1, true, row, parents); err == nil {
		t.Fatal("unassigned corner team accepted")
	}
	row["participant_team_id"] = json.RawMessage(`"team-a"`)
	row["call_count"] = json.RawMessage(`4`)
	if err := ValidateRelations("match_schedule_calls", "event", 1, true, row, parents); err == nil {
		t.Fatal("fourth call accepted")
	}
}

// TestMatchPatchRejectsInvalidValueShapes keeps scalar and scoring JSON validation independent of storage.
func TestMatchPatchRejectsInvalidValueShapes(t *testing.T) {
	for _, fields := range []map[string]json.RawMessage{
		{"status": json.RawMessage(`"unknown"`)},
		{"schedule_number": json.RawMessage(`-1`)},
		{"bracket_number": json.RawMessage(`1.5`)},
		{"properties": json.RawMessage(`[]`)},
		{"properties": json.RawMessage(`{"red":{},"blue":{}}`)},
	} {
		if err := ValidateMatchPatch(fields); err == nil {
			t.Fatal("invalid match value accepted")
		}
	}
}

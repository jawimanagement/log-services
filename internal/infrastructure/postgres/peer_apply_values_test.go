package postgres

import (
	"encoding/json"
	"testing"
)

// TestPeerScalarValuesRejectCoercion ensures strings/numbers/booleans retain their source JSON meaning.
func TestPeerScalarValuesRejectCoercion(t *testing.T) {
	for _, test := range []struct {
		raw, category, name string
		nullable, want      bool
	}{
		{`1`, "N", "int4", false, true}, {`"1"`, "N", "int4", false, false},
		{`"pending"`, "E", "match_status", false, true}, {`1`, "E", "match_status", false, false},
		{`true`, "B", "bool", false, true}, {`"true"`, "B", "bool", false, false},
		{`"2026-11-24"`, "D", "timestamptz", false, true}, {`42`, "D", "timestamptz", false, false},
		{`null`, "S", "text", true, true}, {`null`, "S", "text", false, false},
		{`{"score":1}`, "U", "jsonb", false, true}, {`1`, "S", "text", false, false},
	} {
		if got := validJSONColumn(json.RawMessage(test.raw), test.category, test.name, test.nullable); got != test.want {
			t.Fatalf("unexpected scalar acceptance: %s/%s", test.name, test.raw)
		}
	}
}

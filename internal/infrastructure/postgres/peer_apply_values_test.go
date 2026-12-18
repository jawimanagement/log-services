package postgres

import (
	"encoding/json"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	app "github.com/jawimanagement/log-services/internal/application/peersync"
	domain "github.com/jawimanagement/log-services/internal/domain/peersync"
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

// TestMissingOperatorAccountIsReportedDistinctly separates unsynchronized accounts from late-arriving records.
func TestMissingOperatorAccountIsReportedDistinctly(t *testing.T) {
	for constraint, code := range map[string]string{"match_schedule_created_by_fkey": "MISSING_OPERATOR_ACCOUNT", "draw_updated_by_fkey": "MISSING_OPERATOR_ACCOUNT", "draw_weight_id_fkey": "MISSING_DEPENDENCY"} {
		var failure *app.ApplyFailure
		if err := classifyApplication(&pgconn.PgError{Code: "23503", ConstraintName: constraint}); !errors.As(err, &failure) || failure.Code != code || failure.State != domain.Waiting {
			t.Fatalf("%s classified as %v", constraint, err)
		}
	}
}

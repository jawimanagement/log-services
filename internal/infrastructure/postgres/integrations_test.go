package postgres

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"github.com/jawimanagement/log-services/internal/application/integrations"
	"github.com/jawimanagement/log-services/internal/infrastructure/secrets"
	"testing"
)

type integrationCatalog struct{}

// Tables supplies a source contract while real PostgreSQL owns revision transactions.
func (integrationCatalog) Tables(context.Context) ([]integrations.Table, error) {
	return []integrations.Table{{Name: "events", Schema: "public", ColumnCount: 1, Columns: []integrations.Column{{Name: "id", Type: "character(26)", NotNull: true, Primary: true}}}}, nil
}

type integrationProbe struct{ fail bool }

// Check simulates a destination being offline without destination writes.
func (p *integrationProbe) Check(context.Context, integrations.Settings, []integrations.Table) error {
	if p.fail {
		return errors.New("private connection credentials must not escape")
	}
	return nil
}

// TestIntegrationRevisions exercises proof consumption, expiration and saved-password revisions.
func TestIntegrationRevisions(t *testing.T) {
	store, ctx := testStore(t)
	if _, err := store.Prepare(ctx, func() {}); err != nil {
		t.Fatal(err)
	}
	vault, _ := secrets.New(base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{9}, 32)))
	probe := &integrationProbe{}
	app := &integrations.Service{Store: store, Catalog: integrationCatalog{}, Probe: probe, Secrets: vault, SourceID: integrations.NewID(), SourceName: "test-source"}
	input := integrations.Settings{Name: "Test copy", Host: "127.0.0.1", Port: 5432, DatabaseName: "copy", Username: "worker", Password: "private-password", TLSMode: "disable", ConnectTimeoutSecs: 5, Tables: []string{"events"}, MaxAttempts: 3, InitialDelaySecs: 5, MaxDelaySecs: 300}
	proof, err := app.Test(ctx, input)
	if err != nil || !proof.Passed {
		t.Fatalf("test failed: %v", err)
	}
	changed := input
	changed.MaxAttempts = 4
	if _, err := app.Save(ctx, integrations.SaveRequest{Settings: changed, TestID: proof.ID}); err == nil {
		t.Fatal("changed settings reused a test")
	}
	var fingerprint string
	if err := store.pool.QueryRow(ctx, `SELECT fingerprint FROM log_service_database_connection_tests WHERE id=$1`, proof.ID).Scan(&fingerprint); err != nil {
		t.Fatal(err)
	}
	rejected := input
	rejected.TLSMode = "invalid"
	if _, err := store.SaveIntegration(ctx, integrations.Revision{Settings: rejected, SourceID: app.SourceID, SourceSchema: "public", RevisionID: integrations.NewID(), TestID: proof.ID, Fingerprint: fingerprint, Ciphertext: []byte("test-only")}); err == nil {
		t.Fatal("invalid revision unexpectedly committed")
	}
	// The failed transaction must release its consumed proof for a valid subsequent save.
	detail, err := app.Save(ctx, integrations.SaveRequest{Settings: input, TestID: proof.ID})
	if err != nil {
		t.Fatal(err)
	}
	if detail.Enabled || detail.RevisionNumber != 1 || !detail.PasswordSet {
		t.Fatalf("unexpected revision: %+v", detail)
	}
	encoded, _ := json.Marshal(detail)
	if bytes.Contains(encoded, []byte(input.Password)) || bytes.Contains(encoded, []byte("ciphertext")) {
		t.Fatal("read model exposed password")
	}
	if _, err := app.Save(ctx, integrations.SaveRequest{Settings: input, TestID: proof.ID}); err == nil {
		t.Fatal("test consumed twice")
	}
	stored, err := store.LoadIntegration(ctx, app.SourceID, detail.ID)
	if err != nil {
		t.Fatal(err)
	}
	password, err := vault.Decrypt(stored.Ciphertext, detail.RevisionID)
	if err != nil || password != input.Password {
		t.Fatal("encrypted password not recoverable")
	}
	updated := input
	updated.ID = detail.ID
	updated.BaseRevisionID = detail.RevisionID
	updated.Password = ""
	updated.UseStoredPassword = true
	updated.MaxAttempts = 4
	nextProof, err := app.Test(ctx, updated)
	if err != nil {
		t.Fatal(err)
	}
	next, err := app.Save(ctx, integrations.SaveRequest{Settings: updated, TestID: nextProof.ID})
	if err != nil || next.RevisionNumber != 2 || next.MaxAttempts != 4 {
		t.Fatalf("update failed: %v", err)
	}
	if _, err := app.Test(ctx, updated); err == nil {
		t.Fatal("stale editor accepted")
	}
	var revisions int
	if err := store.pool.QueryRow(ctx, `SELECT count(*) FROM log_service_database_revisions WHERE database_id=$1`, detail.ID).Scan(&revisions); err != nil || revisions != 2 {
		t.Fatal("previous revision lost")
	}
	probe.fail = true
	failed, err := app.Test(ctx, input)
	if err != nil || failed.Passed {
		t.Fatal("offline connection passed")
	}
	if _, err := app.Save(ctx, integrations.SaveRequest{Settings: input, TestID: failed.ID}); err == nil {
		t.Fatal("failed test allowed save")
	}
	probe.fail = false
	expired, err := app.Test(ctx, input)
	if err != nil {
		t.Fatal(err)
	}
	_, err = store.pool.Exec(ctx, `UPDATE log_service_database_connection_tests SET checked_at=now()-interval '20 minutes',expires_at=now()-interval '10 minutes' WHERE id=$1`, expired.ID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := app.Save(ctx, integrations.SaveRequest{Settings: input, TestID: expired.ID}); err == nil {
		t.Fatal("expired test allowed save")
	}
}

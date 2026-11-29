package postgres

import (
	"bytes"
	"encoding/base64"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jawimanagement/log-services/internal/application/integrations"
	"github.com/jawimanagement/log-services/internal/infrastructure/secrets"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"testing"
)

// TestDeliveryBudgetAndManualRetry exercises real attempts, crash fencing and a paused queue in an isolated schema.
func TestDeliveryBudgetAndManualRetry(t *testing.T) {
	store, ctx := testStore(t)
	if _, err := store.Prepare(ctx, func() {}); err != nil {
		t.Fatal(err)
	}
	vault, _ := secrets.New(base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{3}, 32)))
	app := &integrations.Service{Store: store, Catalog: integrationCatalog{}, Probe: &integrationProbe{}, Secrets: vault, SourceID: integrations.NewID(), SourceName: "test"}
	settings := integrations.Settings{Name: "Offline test", Host: "127.0.0.1", Port: 1, DatabaseName: "test", Username: "test", Password: "test", TLSMode: "disable", ConnectTimeoutSecs: 1, Tables: []string{"events"}, MaxAttempts: 3, InitialDelaySecs: 1, MaxDelaySecs: 2}
	tested, err := app.Test(ctx, settings)
	if err != nil {
		t.Fatal(err)
	}
	detail, err := app.Save(ctx, integrations.SaveRequest{Settings: settings, TestID: tested.ID})
	if err != nil {
		t.Fatal(err)
	}
	receipt, delivery := integrations.NewID(), integrations.NewID()
	if _, err := store.pool.Exec(ctx, `INSERT INTO log_service_log_receipts(id,source_id,log_id,source_created_at,reference_table,reference_column,reference_value,audit_snapshot,change_operation,change_schema,change_row,change_captured_at,source_transaction)VALUES($1,$2,$3,0,'events','id',$4,'{"status":"success"}','upsert','public','{}',now(),'budget-test')`, receipt, app.SourceID, integrations.NewID(), integrations.NewID()); err != nil {
		t.Fatal(err)
	}
	if _, err := store.pool.Exec(ctx, `INSERT INTO log_service_deliveries(id,receipt_id,database_id,revision_id)VALUES($1,$2,$3,$4)`, delivery, receipt, detail.ID, detail.RevisionID); err != nil {
		t.Fatal(err)
	}
	if err := store.SetControl(ctx, true, integrations.NewID()); err != nil {
		t.Fatal(err)
	}
	scheduler, err := river.NewClient(riverpgxv5.New(store.pool), &river.Config{Schema: store.schema})
	if err != nil {
		t.Fatal(err)
	}
	runtime := &Runtime{store: store, sourceID: app.SourceID, workerID: integrations.NewID(), vault: vault, scheduler: scheduler}
	args := DeliveryArgs{DatabaseID: detail.ID, RevisionID: detail.RevisionID, Transaction: "budget-test"}
	for range 3 {
		_ = runtime.deliver(ctx, args)
		if _, err := store.pool.Exec(ctx, `UPDATE log_service_deliveries SET next_attempt_at=now() WHERE id=$1 AND status='retry_waiting'`, delivery); err != nil {
			t.Fatal(err)
		}
	}
	var state string
	var count int
	if err := store.pool.QueryRow(ctx, `SELECT status,attempt_count FROM log_service_deliveries WHERE id=$1`, delivery).Scan(&state, &count); err != nil {
		t.Fatal(err)
	}
	if state != "needs_attention" || count != 3 {
		t.Fatalf("unexpected budget state %s %d", state, count)
	}
	if err := runtime.Retry(ctx, delivery); err != nil {
		t.Fatal(err)
	}
	var cycle int
	if err := store.pool.QueryRow(ctx, `SELECT status,attempt_count,retry_cycle FROM log_service_deliveries WHERE id=$1`, delivery).Scan(&state, &count, &cycle); err != nil {
		t.Fatal(err)
	}
	if state != "queued" || count != 0 || cycle != 2 {
		t.Fatalf("manual retry failed: %s %d %d", state, count, cycle)
	}
	if err := store.SetControl(ctx, false, integrations.NewID()); err != nil {
		t.Fatal(err)
	}
	_ = runtime.deliver(ctx, args)
	if err := store.pool.QueryRow(ctx, `SELECT attempt_count FROM log_service_deliveries WHERE id=$1`, delivery).Scan(&count); err != nil || count != 0 {
		t.Fatal("pause spent an attempt")
	}
	if err := store.SetControl(ctx, true, integrations.NewID()); err != nil {
		t.Fatal(err)
	}
	claimed, _, err := runtime.claim(ctx, args)
	if err != nil || len(claimed) != 1 {
		t.Fatal("claim failed", err)
	}
	if _, err := store.pool.Exec(ctx, `UPDATE log_service_delivery_attempts SET lease_expires_at=started_at+interval '1 microsecond' WHERE id=$1`, claimed[0].AttemptID); err != nil {
		t.Fatal(err)
	}
	second, _, err := runtime.claim(ctx, args)
	if err != nil || len(second) != 1 || second[0].Attempts != 2 {
		t.Fatal("interrupted attempt not recovered", err)
	}
}

// TestDatabaseFailureClassification distinguishes temporary conflicts from permanent schema/permission failures.
func TestDatabaseFailureClassification(t *testing.T) {
	for _, code := range []string{"40P01", "40001", "08006", "57P03"} {
		if classifyDelivery(&pgconn.PgError{Code: code}).Permanent {
			t.Fatal(code)
		}
	}
	for _, code := range []string{"42501", "42P01", "23503"} {
		if !classifyDelivery(&pgconn.PgError{Code: code}).Permanent {
			t.Fatal(code)
		}
	}
}

package postgres

import (
	"testing"
	"time"

	"github.com/jawimanagement/log-services/internal/application/management"
)

// TestManagementPersistsControl verifies real database state, actor identity and heartbeat reads.
func TestManagementPersistsControl(t *testing.T) {
	store, ctx := testStore(t)
	if _, err := store.Prepare(ctx, func() {}); err != nil {
		t.Fatal(err)
	}
	app := &management.Service{Store: store, WorkerID: "01JAAAAAAAAAAAAAAAAAAAAAAA", Version: "test", StartedAt: time.Now().UTC()}
	if err := app.Beat(ctx, false); err != nil {
		t.Fatal(err)
	}
	before, err := app.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if before.Control.Enabled || before.State != "paused" || before.LastHeartbeatAt.IsZero() || before.Databases == nil {
		t.Fatalf("unexpected fresh state: %+v", before)
	}
	actor := "01JBBBBBBBBBBBBBBBBBBBBBBB"
	after, err := app.SetEnabled(ctx, true, actor)
	if err != nil {
		t.Fatal(err)
	}
	if !after.Control.Enabled || after.State != "degraded" || after.DeliveryAvailable || after.Control.UpdatedBy == nil || *after.Control.UpdatedBy != actor {
		t.Fatalf("unexpected enabled state: %+v", after)
	}
	if _, err := store.Prepare(ctx, func() {}); err != nil {
		t.Fatal(err)
	}
	persisted, err := app.Status(ctx)
	if err != nil || !persisted.Control.Enabled {
		t.Fatalf("saved preference lost after restart: %v", err)
	}
	if _, err := app.SetEnabled(ctx, false, actor); err != nil {
		t.Fatal(err)
	}
	var state string
	if err := store.pool.QueryRow(ctx, `SELECT state FROM log_service_worker_heartbeats WHERE worker_id=$1`, app.WorkerID).Scan(&state); err != nil || state != "paused" {
		t.Fatalf("heartbeat not paused: %s %v", state, err)
	}
}

package postgres

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5"
	peerapp "github.com/jawimanagement/log-services/internal/application/peersync"
	domain "github.com/jawimanagement/log-services/internal/domain/peersync"
)

// localFixture installs guards on a minimal isolated schedule table without touching real scoring rows.
func localFixture(t *testing.T) (*Store, context.Context) {
	t.Helper()
	store, ctx := testStore(t)
	conn, err := pgx.ConnectConfig(ctx, store.pool.Config().ConnConfig.Copy())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	if _, err := conn.Exec(ctx, "CREATE SCHEMA "+pgx.Identifier{store.schema}.Sanitize()); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, `CREATE TABLE match_schedule(id text PRIMARY KEY,events_id text,arena integer,status text,schedule_number integer,properties jsonb,updated_at double precision);
CREATE TABLE log_service_source_changes(source_transaction text,reference_table text,reference_value text);
CREATE TABLE contingent(id text PRIMARY KEY,events_id text,name text);
CREATE TABLE participant_team(id text PRIMARY KEY,events_id text,contingent_id text REFERENCES contingent(id),weight_id text);
INSERT INTO match_schedule VALUES('`+peerGroup+`','`+peerEvent+`',1,'pending',12,'{}',0)`); err != nil {
		t.Fatal(err)
	}
	if err := PreparePeerScoring(ctx, conn, store.schema); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, `INSERT INTO log_service_peer_local_control(singleton,node_id,enabled) VALUES(true,'`+peerOrigin+`',true);
INSERT INTO log_service_peer_bindings VALUES('match_schedule','`+peerGroup+`','`+peerEvent+`',1)`); err != nil {
		t.Fatal(err)
	}
	for _, scope := range []string{"planning", "execution"} {
		if _, err := conn.Exec(ctx, `INSERT INTO log_service_peer_ownership(event_id,entity_kind,entity_id,ownership_scope,arena,owner_node_id,authority_epoch,record_version) VALUES($1,'match_schedule',$2,$3,1,$4,1,0)`, peerEvent, peerGroup, scope, peerOrigin); err != nil {
			t.Fatal(err)
		}
		if _, err := conn.Exec(ctx, `INSERT INTO log_service_peer_local_grants VALUES('match_schedule',$1,$2,$3,1)`, peerGroup, scope, peerOrigin); err != nil {
			t.Fatal(err)
		}
	}
	return store, ctx
}

// auditedLocalWrite executes supplied fixture SQL and records successful source capture in the same transaction.
func auditedLocalWrite(ctx context.Context, store *Store, statement string, audit bool) error {
	tx, err := store.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer rollback(tx)
	if _, err := tx.Exec(ctx, statement); err != nil {
		return err
	}
	if audit {
		if _, err := tx.Exec(ctx, `INSERT INTO log_service_source_changes SELECT pg_current_xact_id()::text,'match_schedule',id FROM match_schedule`); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}

// TestLocalCaptureScopedPatchesAndReplay coalesces writes, preserves planning values and seals stable IDs.
func TestLocalCaptureScopedPatchesAndReplay(t *testing.T) {
	store, ctx := localFixture(t)
	if err := auditedLocalWrite(ctx, store, `SELECT set_config('log_service.peer_intent','execution',true); UPDATE match_schedule SET status='running',updated_at=1; UPDATE match_schedule SET properties='{"blue":{"score":1}}',updated_at=2`, true); err != nil {
		t.Fatal(err)
	}
	g, err := store.NextLocal(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := g.Validate(); err != nil {
		t.Fatal(err)
	}
	if len(g.Changes) != 1 || g.Changes[0].Scope != "execution" || g.Changes[0].Version.Expected != 0 || g.Changes[0].Version.Result != 1 {
		t.Fatalf("invalid scoped/coalesced group: %+v", g)
	}
	if _, exists := g.Changes[0].Fields["schedule_number"]; exists {
		t.Fatal("execution patch contains planning number")
	}
	var version int
	if err := store.pool.QueryRow(ctx, "SELECT record_version FROM log_service_peer_ownership WHERE ownership_scope='execution'").Scan(&version); err != nil || version != 1 {
		t.Fatal("coalesced mutation advanced multiple versions")
	}
	retry, err := store.NextLocal(ctx)
	if err != nil || retry.Digest != g.Digest || retry.ID != g.ID {
		t.Fatal("retry changed sealed group identity")
	}
	ledger, _ := testStore(t)
	if _, err := ledger.Prepare(ctx, func() {}); err != nil {
		t.Fatal(err)
	}
	if _, err := ledger.pool.Exec(ctx, `INSERT INTO log_service_peer_nodes(id,name,capabilities,is_local) VALUES($1,'local',ARRAY['arena','centralized'],true)`, peerOrigin); err != nil {
		t.Fatal(err)
	}
	remote := "01M80TQZZWD6H6T8Q3KF7XHY32"
	statements := []string{
		`INSERT INTO log_service_peer_nodes(id,name,capabilities) VALUES('` + remote + `','remote',ARRAY['centralized'])`,
		`INSERT INTO log_service_peers(node_id,endpoint,enabled) VALUES('` + remote + `','http://localhost:3012',true)`,
		`INSERT INTO log_service_peer_credentials(id,peer_node_id,secret_ciphertext) VALUES('credential','` + remote + `',decode('01','hex'))`,
		`INSERT INTO log_service_peer_routes(id,peer_node_id,revision_number,scopes,credential_revision_id,enabled) VALUES('route','` + remote + `',1,'[{"event_id":"` + peerEvent + `","all_arenas":true}]','credential',true)`,
	}
	for _, statement := range statements {
		if _, err := ledger.pool.Exec(ctx, statement); err != nil {
			t.Fatal(err)
		}
	}
	if err := ledger.CaptureLocal(ctx, g); err != nil {
		t.Fatal(err)
	}
	// Simulate a crash after service commit but before source captured marker.
	pipeline := peerapp.LocalCapture{OriginNodeID: peerOrigin, Source: store, Ledger: ledger}
	if err := pipeline.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	var count int
	if err := ledger.pool.QueryRow(ctx, "SELECT count(*) FROM log_service_peer_groups").Scan(&count); err != nil || count != 1 {
		t.Fatal("replay duplicated captured group")
	}
	if err := ledger.pool.QueryRow(ctx, "SELECT count(*) FROM log_service_peer_forwarding").Scan(&count); err != nil || count != 1 {
		t.Fatal("route membership was not frozen exactly once")
	}
	if _, err := ledger.pool.Exec(ctx, `INSERT INTO log_service_sources(id,name) VALUES($1,'local')`, peerOrigin); err != nil {
		t.Fatal(err)
	}
	if _, err := ledger.pool.Exec(ctx, `INSERT INTO log_service_log_receipts(id,source_id,log_id,source_created_at,reference_table,reference_column,reference_value,audit_snapshot,status,ignore_reason,completed_at,source_transaction) VALUES($1::text,$2::text,$1::text,0,'match_schedule','id',$1::text,'{"status":"success"}','ignored','unselected_table',now(),$3)`, peerGroup, peerOrigin, g.OriginTransactionID); err != nil {
		t.Fatal(err)
	}
	runtime := &Runtime{store: ledger, sourceID: peerOrigin}
	acks, err := runtime.Acknowledgments(ctx)
	if err != nil || len(acks) != 0 {
		t.Fatal("pending peer obligation was acknowledged as processed")
	}
	if _, err := ledger.pool.Exec(ctx, "UPDATE log_service_peer_forwarding SET state='delivered',delivered_at=now()"); err != nil {
		t.Fatal(err)
	}
	acks, err = runtime.Acknowledgments(ctx)
	if err != nil || len(acks) != 1 {
		t.Fatal("resolved peer obligation did not release source acknowledgment")
	}
	next, err := store.NextLocal(ctx)
	if err != nil || next.ID != "" {
		t.Fatal("source capture was not acknowledged")
	}
}

// TestLocalGuardRejectsBypassAndStaleAuthority proves direct SQL cannot bypass current ownership/epoch/audit checks.
func TestLocalGuardRejectsBypassAndStaleAuthority(t *testing.T) {
	store, ctx := localFixture(t)
	if err := auditedLocalWrite(ctx, store, "UPDATE match_schedule SET status='running'", false); err == nil {
		t.Fatal("unaudited direct write committed")
	}
	if _, err := store.pool.Exec(ctx, "UPDATE log_service_peer_ownership SET authority_epoch=2 WHERE ownership_scope='execution'"); err != nil {
		t.Fatal(err)
	}
	if err := auditedLocalWrite(ctx, store, "UPDATE match_schedule SET status='running'", true); err == nil {
		t.Fatal("stale local grant accepted")
	}
	if _, err := store.pool.Exec(ctx, "UPDATE log_service_peer_ownership SET authority_epoch=1,owner_node_id=$1 WHERE ownership_scope='execution'", peerEvent); err != nil {
		t.Fatal(err)
	}
	if err := auditedLocalWrite(ctx, store, "UPDATE match_schedule SET status='running'", true); err == nil {
		t.Fatal("another owner accepted")
	}
	// Planning remains writable even though execution belongs to another node.
	if err := auditedLocalWrite(ctx, store, "UPDATE match_schedule SET schedule_number=20", true); err != nil {
		t.Fatal(err)
	}
	g, err := store.NextLocal(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(g.Changes) != 1 || g.Changes[0].Scope != "planning" {
		t.Fatal("planning write changed execution scope")
	}
	var status string
	if err := store.pool.QueryRow(ctx, "SELECT status FROM match_schedule").Scan(&status); err != nil || status != "pending" {
		t.Fatal("rejected write changed scoring data")
	}
}

// TestLocalCrossEventTransactionRollsBack keeps event streams atomic instead of silently splitting writes.
func TestLocalCrossEventTransactionRollsBack(t *testing.T) {
	store, ctx := localFixture(t)
	other := "01M80TQZZWD6H6T8Q3KF7XHY32"
	if _, err := store.pool.Exec(ctx, `INSERT INTO log_service_peer_bindings VALUES('match_schedule',$1,$1,1);
`, other); err != nil {
		t.Fatal(err)
	}
	if _, err := store.pool.Exec(ctx, `INSERT INTO log_service_peer_ownership(event_id,entity_kind,entity_id,ownership_scope,arena,owner_node_id,authority_epoch,record_version) VALUES($1,'match_schedule',$1,'planning',1,$2,1,0),($1,'match_schedule',$1,'execution',1,$2,1,0)`, other, peerOrigin); err != nil {
		t.Fatal(err)
	}
	for _, scope := range []string{"planning", "execution"} {
		if _, err := store.pool.Exec(ctx, `INSERT INTO log_service_peer_local_grants VALUES('match_schedule',$1,$2,$3,1)`, other, scope, peerOrigin); err != nil {
			t.Fatal(err)
		}
	}
	if err := auditedLocalWrite(ctx, store, `UPDATE match_schedule SET schedule_number=15; INSERT INTO match_schedule VALUES('`+other+`','`+other+`',1,'pending',1,'{}',0)`, true); err == nil {
		t.Fatal("cross-event group accepted")
	}
	var number int
	if err := store.pool.QueryRow(ctx, "SELECT schedule_number FROM match_schedule WHERE id=$1", peerGroup).Scan(&number); err != nil || number != 12 {
		t.Fatal("cross-event failure did not roll back first write")
	}
}

// TestLocalGuardDefinitionDriftBlocksStartup verifies function/trigger bodies as well as metadata tables.
func TestLocalGuardDefinitionDriftBlocksStartup(t *testing.T) {
	store, ctx := localFixture(t)
	conn, err := pgx.ConnectConfig(ctx, store.pool.Config().ConnConfig.Copy())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	if _, err := conn.Exec(ctx, "DROP TRIGGER log_service_peer_capture ON match_schedule"); err != nil {
		t.Fatal(err)
	}
	if err := PreparePeerScoring(ctx, conn, store.schema); err == nil {
		t.Fatal("missing ownership guard accepted")
	}
}

// TestFieldPolicyMatchesStorage catches divergence between domain policy and embedded SQL rules.
func TestFieldPolicyMatchesStorage(t *testing.T) {
	store, ctx := localFixture(t)
	rows, err := store.pool.Query(ctx, "SELECT entity_kind,field_name,ownership_scope FROM log_service_peer_field_policy")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var kind, field, scope string
		if err := rows.Scan(&kind, &field, &scope); err != nil {
			t.Fatal(err)
		}
		for _, intent := range []domain.OwnershipScope{domain.Planning, domain.Execution} {
			expected := scope
			if scope == "intent" {
				expected = string(intent)
			}
			actual, ok := domain.FieldScope(kind, field, intent)
			if !ok || string(actual) != expected {
				t.Fatalf("field policy diverged: %s.%s", kind, field)
			}
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
}

// TestLocalMixedDeletionAndDisabledCompatibility rejects unsafe deletion and preserves disabled behavior.
func TestLocalMixedDeletionAndDisabledCompatibility(t *testing.T) {
	store, ctx := localFixture(t)
	if _, err := store.pool.Exec(ctx, "TRUNCATE match_schedule"); err == nil {
		t.Fatal("truncate bypassed ownership capture")
	}
	if err := auditedLocalWrite(ctx, store, "DELETE FROM match_schedule", true); err == nil {
		t.Fatal("mixed schedule deletion accepted without explicit handler")
	}
	if _, err := store.pool.Exec(ctx, "UPDATE log_service_peer_local_control SET enabled=false"); err != nil {
		t.Fatal(err)
	}
	if err := auditedLocalWrite(ctx, store, "UPDATE match_schedule SET status='running'", false); err != nil {
		t.Fatal("disabled peer mode changed normal write behavior")
	}
	var count int
	if err := store.pool.QueryRow(ctx, "SELECT count(*) FROM log_service_peer_local_groups").Scan(&count); err != nil || count != 0 {
		t.Fatal("disabled mode captured peer facts")
	}
}

// TestLocalPrerequisitesAndTombstones verifies parent-first creates and child-first deletes remain whole groups.
func TestLocalPrerequisitesAndTombstones(t *testing.T) {
	store, ctx := localFixture(t)
	parent, child := "01M80TQZZWD6H6T8Q3KF7XHY32", "01M80TQZZWD6H6T8Q3KF7XHY33"
	for kind, id := range map[string]string{"contingent": parent, "participant_team": child} {
		if _, err := store.pool.Exec(ctx, `INSERT INTO log_service_peer_bindings VALUES($1,$2,$3,0)`, kind, id, peerEvent); err != nil {
			t.Fatal(err)
		}
		if _, err := store.pool.Exec(ctx, `INSERT INTO log_service_peer_ownership(event_id,entity_kind,entity_id,ownership_scope,arena,owner_node_id,authority_epoch,record_version) VALUES($1,$2,$3,'planning',0,$4,1,0)`, peerEvent, kind, id, peerOrigin); err != nil {
			t.Fatal(err)
		}
		if _, err := store.pool.Exec(ctx, `INSERT INTO log_service_peer_local_grants VALUES($1,$2,'planning',$3,1)`, kind, id, peerOrigin); err != nil {
			t.Fatal(err)
		}
	}
	for _, deleting := range []bool{false, true} {
		tx, err := store.pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		statement := `INSERT INTO contingent VALUES('` + parent + `','` + peerEvent + `','demo'); INSERT INTO participant_team VALUES('` + child + `','` + peerEvent + `','` + parent + `',null)`
		if deleting {
			statement = `DELETE FROM participant_team; DELETE FROM contingent`
		}
		if _, err := tx.Exec(ctx, statement); err != nil {
			_ = tx.Rollback(ctx)
			t.Fatal(err)
		}
		if _, err := tx.Exec(ctx, `INSERT INTO log_service_source_changes VALUES(pg_current_xact_id()::text,'contingent',$1),(pg_current_xact_id()::text,'participant_team',$2)`, parent, child); err != nil {
			_ = tx.Rollback(ctx)
			t.Fatal(err)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		g, err := store.NextLocal(ctx)
		if err != nil {
			t.Fatal(err)
		}
		first := "contingent"
		if deleting {
			first = "participant_team"
		}
		if len(g.Changes) != 2 || g.Changes[0].Entity.Kind != first || len(g.Changes[1].Dependencies) != 1 || g.Changes[1].Dependencies[0] != g.Changes[0].ID {
			t.Fatalf("incorrect transaction dependency order: %+v", g)
		}
		for _, c := range g.Changes {
			if deleting && (c.Operation != "delete" || len(c.Fields) != 0 || c.Version.Expected != 1 || c.Version.Result != 2) {
				t.Fatal("invalid versioned tombstone")
			}
		}
		if err := store.MarkLocalCaptured(ctx, g); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := store.pool.Exec(ctx, `INSERT INTO contingent VALUES($1,$2,'resurrect')`, parent, peerEvent); err == nil {
		t.Fatal("tombstone recreated without explicit restoration")
	}
}

// TestLocalConcurrentScopesSerialize verifies the guard locks before rows and scope versions remain independent.
func TestLocalConcurrentScopesSerialize(t *testing.T) {
	store, ctx := localFixture(t)
	first, err := pgx.ConnectConfig(ctx, store.pool.Config().ConnConfig.Copy())
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close(ctx)
	second, err := pgx.ConnectConfig(ctx, store.pool.Config().ConnConfig.Copy())
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close(ctx)
	one, err := first.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer rollback(one)
	if _, err := one.Exec(ctx, `SELECT set_config('log_service.peer_intent','execution',true); UPDATE match_schedule SET status='running'`); err != nil {
		t.Fatal(err)
	}
	two, err := second.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := two.Exec(ctx, "SET LOCAL lock_timeout='30ms'"); err != nil {
		_ = two.Rollback(ctx)
		t.Fatal(err)
	}
	if _, err := two.Exec(ctx, "UPDATE match_schedule SET schedule_number=20"); err == nil {
		_ = two.Rollback(ctx)
		t.Fatal("concurrent writer bypassed transaction ordering lock")
	}
	_ = two.Rollback(ctx)
	if _, err := one.Exec(ctx, `INSERT INTO log_service_source_changes VALUES(pg_current_xact_id()::text,'match_schedule',$1)`, peerGroup); err != nil {
		t.Fatal(err)
	}
	if err := one.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := auditedLocalWrite(ctx, store, "UPDATE match_schedule SET schedule_number=20", true); err != nil {
		t.Fatal(err)
	}
	for _, scope := range []string{"execution", "planning"} {
		g, err := store.NextLocal(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if len(g.Changes) != 1 || string(g.Changes[0].Scope) != scope || g.Changes[0].Version.Expected != 0 || g.Changes[0].Version.Result != 1 {
			t.Fatal("concurrent scopes shared a version counter")
		}
		if err := store.MarkLocalCaptured(ctx, g); err != nil {
			t.Fatal(err)
		}
	}
}

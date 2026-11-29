package postgres

import (
	"context"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
)

const peerOrigin = "01M80TQZZWD6H6T8Q3KF7XHY39"
const peerGroup = "01M80TQZZWD6H6T8Q3KF7XHY31"
const peerEvent = "01M80TQZZWD6H6T8Q3KF7XHY30"
const peerDigest = "79358bfc5c98752cdf7d4d5f5b0c6e488ab2da0775c9e61a0fa5eb261d1ed6ae"

// TestPeerForwardUpgradeFromFive freezes existing routes and recovers pilot leases without inventing acceptance.
func TestPeerForwardUpgradeFromFive(t *testing.T) {
	store, ctx := testStore(t)
	all := store.migrations
	store.migrations = all[:5]
	seedPeerStorage(t, store, ctx)
	if _, err := store.pool.Exec(ctx, `UPDATE log_service_peer_forwarding SET state='sending';
 INSERT INTO log_service_peer_attempts(id,forwarding_id,retry_cycle,attempt_number,worker_id,lease_expires_at)
 VALUES('pilot','delivery',1,2,'pilot',clock_timestamp()+interval '1 minute')`); err != nil {
		t.Fatal(err)
	}
	store.migrations = all
	report, err := store.Prepare(ctx, func() {})
	if err != nil || len(report.AppliedVersions) != len(all)-5 || report.AppliedVersions[0] != 6 {
		t.Fatalf("version-five upgrade failed: %v", err)
	}
	var endpoint, credential, state, outcome string
	var claims int
	if err := store.pool.QueryRow(ctx, "SELECT endpoint_snapshot,credential_revision_id,state,claim_count FROM log_service_peer_forwarding").Scan(&endpoint, &credential, &state, &claims); err != nil || endpoint != "http://localhost:3011" || credential != "credential" || state != "retry_waiting" || claims != 2 {
		t.Fatal("upgrade lost frozen route or pilot recovery state")
	}
	if err := store.pool.QueryRow(ctx, "SELECT outcome FROM log_service_peer_attempts WHERE id='pilot'").Scan(&outcome); err != nil || outcome != "interrupted" {
		t.Fatal("upgrade discarded interrupted history")
	}
	if _, err := store.pool.Exec(ctx, "UPDATE log_service_peers SET endpoint='http://localhost:3999'; DROP INDEX log_service_peer_forward_lease_idx"); err != nil {
		t.Fatal(err)
	}
	if report, err := store.Prepare(ctx, func() {}); err != nil || !report.Repaired {
		t.Fatalf("forwarding repair failed: %v", err)
	}
	if err := store.pool.QueryRow(ctx, "SELECT endpoint_snapshot FROM log_service_peer_forwarding").Scan(&endpoint); err != nil || endpoint != "http://localhost:3011" {
		t.Fatal("repair silently retargeted queued obligations")
	}
}

// TestPeerUpgradeFromVersionTwo preserves prior state and installs only the pending additive peer migrations.
func TestPeerUpgradeFromVersionTwo(t *testing.T) {
	store, ctx := testStore(t)
	all := store.migrations
	store.migrations = all[:2]
	if _, err := store.Prepare(ctx, func() {}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.pool.Exec(ctx, "UPDATE log_service_control SET enabled=true; INSERT INTO log_service_sources(id,name) VALUES('"+peerOrigin+"','preserved source')"); err != nil {
		t.Fatal(err)
	}
	store.migrations = all
	report, err := store.Prepare(ctx, func() {})
	if err != nil {
		t.Fatal(err)
	}
	if report.Version != len(all) || len(report.AppliedVersions) != len(all)-2 || report.AppliedVersions[0] != 3 || !report.Enabled {
		t.Fatalf("unexpected upgrade: %+v", report)
	}
	var name string
	if err := store.pool.QueryRow(ctx, "SELECT name FROM log_service_sources WHERE id=$1", peerOrigin).Scan(&name); err != nil || name != "preserved source" {
		t.Fatal("upgrade lost existing source")
	}
	// Older executables must fail verification, not silently operate an unknown schema on restart.
	store.migrations = all[:2]
	if err := store.Verify(ctx); err == nil {
		t.Fatal("old executable accepted schema 3")
	}
	store.migrations = all
	if err := store.Verify(ctx); err != nil {
		t.Fatal(err)
	}
}

// seedPeerStorage creates disabled isolated peer configuration and one durable origin group.
func seedPeerStorage(t *testing.T, store *Store, ctx context.Context) {
	t.Helper()
	if _, err := store.Prepare(ctx, func() {}); err != nil {
		t.Fatal(err)
	}
	statements := []string{
		`INSERT INTO log_service_peer_nodes(id,name,capabilities) VALUES ('` + peerOrigin + `','test',ARRAY['arena','centralized'])`,
		`INSERT INTO log_service_peers(node_id,endpoint) VALUES ('` + peerOrigin + `','http://localhost:3011')`,
		`INSERT INTO log_service_peer_credentials(id,peer_node_id,secret_ciphertext) VALUES ('credential','` + peerOrigin + `',decode('01','hex'))`,
		`INSERT INTO log_service_peer_routes(id,peer_node_id,revision_number,scopes,credential_revision_id) VALUES ('route','` + peerOrigin + `',1,'[{"event_id":"` + peerEvent + `","all_arenas":true,"arenas":[]}]','credential')`,
		`INSERT INTO log_service_peer_groups(origin_node_id,group_id,event_id,origin_transaction_id,origin_sequence,protocol_version,payload_version,digest,canonical_content,received_from_node_id) VALUES ('` + peerOrigin + `','` + peerGroup + `','` + peerEvent + `','pg:1',1,1,1,'` + peerDigest + `',decode('7b7d','hex'),'` + peerOrigin + `')`,
		`INSERT INTO log_service_peer_applications(origin_node_id,group_id) VALUES ('` + peerOrigin + `','` + peerGroup + `')`,
		`INSERT INTO log_service_peer_forwarding(id,origin_node_id,group_id,peer_node_id,route_revision_id) VALUES ('delivery','` + peerOrigin + `','` + peerGroup + `','` + peerOrigin + `','route')`,
		`INSERT INTO log_service_peer_subscriptions(id,generation,peer_node_id,scopes) VALUES ('subscription',1,'` + peerOrigin + `','[{}]')`,
		`INSERT INTO log_service_peer_progress(subscription_id,generation) VALUES ('subscription',1)`,
	}
	for _, statement := range statements {
		if _, err := store.pool.Exec(ctx, statement); err != nil {
			t.Fatal(err)
		}
	}
}

// TestPeerStorageConstraints rejects identity collisions, invalid progress and cross-peer route assignments.
func TestPeerStorageConstraints(t *testing.T) {
	store, ctx := testStore(t)
	seedPeerStorage(t, store, ctx)
	cases := []string{
		`INSERT INTO log_service_peer_groups SELECT * FROM log_service_peer_groups`,
		`UPDATE log_service_peer_groups SET digest='invalid'`,
		`UPDATE log_service_peer_groups SET origin_sequence=0`,
		`UPDATE log_service_peer_applications SET state='applied'`,
		`UPDATE log_service_peer_applications SET state='applying'`,
		`UPDATE log_service_peer_forwarding SET state='delivered'`,
		`UPDATE log_service_peer_forwarding SET route_revision_id='missing'`,
		`UPDATE log_service_peer_progress SET applied_position=1`,
		`INSERT INTO log_service_peer_feed VALUES ('subscription',2,1,'` + peerOrigin + `','` + peerGroup + `')`,
		`DELETE FROM log_service_peer_groups`,
		`UPDATE log_service_peers SET enabled=true,revoked_at=now()`,
	}
	for _, statement := range cases {
		if _, err := store.pool.Exec(ctx, statement); err == nil {
			t.Fatalf("invalid storage change accepted: %s", statement)
		}
	}
	var count int
	if err := store.pool.QueryRow(ctx, "SELECT count(*) FROM log_service_peer_routes WHERE enabled").Scan(&count); err != nil || count != 0 {
		t.Fatal("peer routing enabled during migration")
	}
}

// TestPeerMissingDataRefusesRepair prevents an acknowledged inbox from being silently recreated empty.
func TestPeerMissingDataRefusesRepair(t *testing.T) {
	store, ctx := testStore(t)
	seedPeerStorage(t, store, ctx)
	if _, err := store.pool.Exec(ctx, "DROP TABLE log_service_peer_groups CASCADE"); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Prepare(ctx, func() {}); err == nil || !strings.Contains(err.Error(), "restore durable state") {
		t.Fatalf("missing peer data was not blocked: %v", err)
	}
}

// TestPeerIndexRepairPreservesInbox repairs structural loss without dropping accepted group contents.
func TestPeerIndexRepairPreservesInbox(t *testing.T) {
	store, ctx := testStore(t)
	seedPeerStorage(t, store, ctx)
	if _, err := store.pool.Exec(ctx, "DROP INDEX log_service_peer_application_work_idx"); err != nil {
		t.Fatal(err)
	}
	report, err := store.Prepare(ctx, func() {})
	if err != nil || !report.Repaired {
		t.Fatalf("index repair failed: %+v %v", report, err)
	}
	var count int
	if err := store.pool.QueryRow(ctx, "SELECT count(*) FROM log_service_peer_groups").Scan(&count); err != nil || count != 1 {
		t.Fatal("index repair lost inbox")
	}
}

// TestPeerScoringInstallAndAtomicReceipt verifies repeat installation and effects/receipt rollback together.
func TestPeerScoringInstallAndAtomicReceipt(t *testing.T) {
	store, ctx := testStore(t)
	conn, err := pgx.ConnectConfig(ctx, store.pool.Config().ConnConfig.Copy())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(context.Background())
	if _, err := conn.Exec(ctx, "CREATE SCHEMA "+pgx.Identifier{store.schema}.Sanitize()); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := PreparePeerScoring(ctx, conn, store.schema); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := conn.Exec(ctx, "CREATE TABLE business_effect(id integer PRIMARY KEY)"); err != nil {
		t.Fatal(err)
	}
	tx, err := conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "INSERT INTO business_effect VALUES(1)"); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO log_service_peer_apply_receipts(origin_node_id,group_id,digest,event_id,origin_sequence) VALUES($1,$2,$3,$4,1)`, peerOrigin, peerGroup, peerDigest, peerEvent); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "SELECT missing_peer_function()"); err == nil {
		t.Fatal("failure injection did not fail")
	}
	_ = tx.Rollback(ctx)
	var count int
	if err := conn.QueryRow(ctx, "SELECT (SELECT count(*) FROM business_effect)+(SELECT count(*) FROM log_service_peer_apply_receipts)").Scan(&count); err != nil || count != 0 {
		t.Fatal("effects or receipt survived rollback")
	}
	if _, err := conn.Exec(ctx, `INSERT INTO log_service_peer_apply_receipts(origin_node_id,group_id,digest,event_id,origin_sequence) VALUES($1,$2,$3,$4,1)`, peerOrigin, peerGroup, peerDigest, peerEvent); err != nil {
		t.Fatal(err)
	}
	if err := PreparePeerScoring(ctx, conn, store.schema); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, "DROP TABLE log_service_peer_apply_receipts"); err != nil {
		t.Fatal(err)
	}
	if err := PreparePeerScoring(ctx, conn, store.schema); err == nil {
		t.Fatal("missing receipts silently recreated")
	}
}

// TestPeerFailedUpgradePreservesVersionTwo proves partial peer installation and its history roll back together.
func TestPeerFailedUpgradePreservesVersionTwo(t *testing.T) {
	store, ctx := testStore(t)
	all := append([]migration{}, store.migrations...)
	store.migrations = all[:2]
	if _, err := store.Prepare(ctx, func() {}); err != nil {
		t.Fatal(err)
	}
	store.migrations = append([]migration{}, all...)
	store.migrations[2].sql += "SELECT missing_peer_migration_function();"
	if _, err := store.Prepare(ctx, func() {}); err == nil {
		t.Fatal("failed upgrade succeeded")
	}
	var version int
	if err := store.pool.QueryRow(ctx, "SELECT max(version) FROM log_service_schema_migrations").Scan(&version); err != nil || version != 2 {
		t.Fatal("failed upgrade advanced history")
	}
	var exists bool
	if err := store.pool.QueryRow(ctx, "SELECT to_regclass($1) IS NOT NULL", pgx.Identifier{store.schema, "log_service_peer_groups"}.Sanitize()).Scan(&exists); err != nil || exists {
		t.Fatal("failed upgrade left peer tables")
	}
	store.migrations = all
	if _, err := store.Prepare(ctx, func() {}); err != nil {
		t.Fatal(err)
	}
}

// TestPeerScoringRejectsUnversionedTables leaves unknown scoring metadata and business data untouched.
func TestPeerScoringRejectsUnversionedTables(t *testing.T) {
	store, ctx := testStore(t)
	conn, err := pgx.ConnectConfig(ctx, store.pool.Config().ConnConfig.Copy())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(context.Background())
	if _, err := conn.Exec(ctx, "CREATE SCHEMA "+pgx.Identifier{store.schema}.Sanitize()); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, "CREATE TABLE log_service_peer_apply_receipts(unknown text)"); err != nil {
		t.Fatal(err)
	}
	if err := PreparePeerScoring(ctx, conn, store.schema); err == nil {
		t.Fatal("unversioned metadata accepted")
	}
	var exists bool
	if err := conn.QueryRow(ctx, "SELECT to_regclass($1) IS NOT NULL", pgx.Identifier{store.schema, "log_service_peer_schema"}.Sanitize()).Scan(&exists); err != nil || exists {
		t.Fatal("rejected install left migration history")
	}
}

// TestPeerScoringChecksumMismatch refuses edited infrastructure migrations even when tables look intact.
func TestPeerScoringChecksumMismatch(t *testing.T) {
	store, ctx := testStore(t)
	conn, err := pgx.ConnectConfig(ctx, store.pool.Config().ConnConfig.Copy())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(context.Background())
	if _, err := conn.Exec(ctx, "CREATE SCHEMA "+pgx.Identifier{store.schema}.Sanitize()); err != nil {
		t.Fatal(err)
	}
	if err := PreparePeerScoring(ctx, conn, store.schema); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, "UPDATE log_service_peer_schema SET checksum='edited'"); err != nil {
		t.Fatal(err)
	}
	if err := PreparePeerScoring(ctx, conn, store.schema); err == nil {
		t.Fatal("edited receipt migration accepted")
	}
}

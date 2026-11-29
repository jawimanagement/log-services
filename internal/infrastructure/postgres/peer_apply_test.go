package postgres

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/jackc/pgx/v5"
	app "github.com/jawimanagement/log-services/internal/application/peersync"
	"github.com/jawimanagement/log-services/internal/application/synchronization"
	domain "github.com/jawimanagement/log-services/internal/domain/peersync"
)

const teamA = "01M80TQZZWD6H6T8Q3KF7XHY32"
const teamB = "01M80TQZZWD6H6T8Q3KF7XHY33"
const actorID = "01M80TQZZWD6H6T8Q3KF7XHY36"

// TestPeerApplicationAuditWithoutDestinations verifies peer-only audit ingestion and restart-safe source registration.
func TestPeerApplicationAuditWithoutDestinations(t *testing.T) {
	scoring, ctx := scoringApplyFixture(t)
	ledger, _ := testStore(t)
	if _, err := ledger.Prepare(ctx, func() {}); err != nil {
		t.Fatal(err)
	}
	if err := ledger.EnsureSource(ctx, peerOrigin, "peer-only scoring"); err != nil {
		t.Fatal(err)
	}
	if _, err := scoring.Apply(ctx, finishGroup(t)); err != nil {
		t.Fatal(err)
	}
	runtime := &Runtime{store: ledger, source: scoring, sourceID: peerOrigin}
	pipeline := synchronization.Service{Source: scoring, Ledger: runtime}
	if err := pipeline.Ingest(ctx); err != nil {
		t.Fatal(err)
	}
	var processed, ignored, destinations int
	if err := scoring.pool.QueryRow(ctx, "SELECT count(*) FROM logs WHERE processed").Scan(&processed); err != nil {
		t.Fatal(err)
	}
	if err := ledger.pool.QueryRow(ctx, "SELECT (SELECT count(*) FROM log_service_log_receipts WHERE status='ignored' AND source_acknowledged_at IS NOT NULL), (SELECT count(*) FROM log_service_external_databases)").Scan(&ignored, &destinations); err != nil {
		t.Fatal(err)
	}
	if processed != 2 || ignored != 2 || destinations != 0 {
		t.Fatalf("peer-only audit progress: processed=%d ignored=%d destinations=%d", processed, ignored, destinations)
	}
	var uninitialized bool
	if err := ledger.pool.QueryRow(ctx, "SELECT initialized_at IS NULL FROM log_service_sources WHERE id=$1", peerOrigin).Scan(&uninitialized); err != nil || !uninitialized {
		t.Fatal("source registration fabricated a completed baseline")
	}
	if _, err := ledger.pool.Exec(ctx, "UPDATE log_service_sources SET initialized_at='2026-01-01Z' WHERE id=$1", peerOrigin); err != nil {
		t.Fatal(err)
	}
	if err := ledger.EnsureSource(ctx, peerOrigin, "changed name on restart"); err != nil {
		t.Fatal(err)
	}
	var preserved bool
	if err := ledger.pool.QueryRow(ctx, "SELECT name='peer-only scoring' AND initialized_at='2026-01-01Z'::timestamptz FROM log_service_sources WHERE id=$1", peerOrigin).Scan(&preserved); err != nil || !preserved {
		t.Fatal("repeat source registration replaced persisted identity or baseline")
	}
}

// scoringApplyFixture builds independent scoring storage with real FK/unique constraints, guards and audit capture.
func scoringApplyFixture(t *testing.T) (*Store, context.Context) {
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
	sql := `CREATE TABLE events(id text PRIMARY KEY,name text);
CREATE TABLE users(id text PRIMARY KEY,name text,password text);
CREATE TABLE contingent(id text PRIMARY KEY,events_id text REFERENCES events(id),name text CHECK(name<>'forbidden'));
CREATE TABLE participant_team(id text PRIMARY KEY,events_id text REFERENCES events(id),weight_id text,contingent_id text REFERENCES contingent(id));
CREATE TABLE match_schedule(id text PRIMARY KEY,events_id text NOT NULL REFERENCES events(id),weight_id text NOT NULL,pool integer NOT NULL,schedule_type text NOT NULL,arena integer,
 red_corner text REFERENCES participant_team(id),blue_corner text REFERENCES participant_team(id),winner text REFERENCES participant_team(id),
 next_match_schedule_id text REFERENCES match_schedule(id),next_corner text,status text NOT NULL,properties jsonb NOT NULL,updated_at double precision NOT NULL DEFAULT 0,updated_by text REFERENCES users(id),
 schedule_number integer,bracket_number integer,
 UNIQUE(events_id,weight_id,pool,schedule_type,schedule_number),UNIQUE(events_id,weight_id,pool,bracket_number));
CREATE TABLE logs(id text PRIMARY KEY,operation text,status text,message text,data jsonb,reference_table text,reference_column text,reference_value text,created_at double precision,increment integer,processed boolean);
CREATE TABLE log_service_source_changes(log_id text PRIMARY KEY,sequence bigint GENERATED ALWAYS AS IDENTITY,source_transaction text,reference_table text,reference_value text,row_data jsonb,dependencies jsonb DEFAULT '[]',captured boolean DEFAULT false);
CREATE FUNCTION fixture_capture_audit() RETURNS trigger LANGUAGE plpgsql AS $$ DECLARE snapshot jsonb; BEGIN
 IF NEW.operation<>'delete' THEN EXECUTE format('SELECT to_jsonb(t) FROM %I t WHERE id::text=$1',NEW.reference_table) INTO snapshot USING NEW.reference_value; END IF;
 INSERT INTO log_service_source_changes(log_id,source_transaction,reference_table,reference_value,row_data) VALUES(NEW.id,pg_current_xact_id()::text,NEW.reference_table,NEW.reference_value,snapshot); RETURN NEW; END $$;
CREATE TRIGGER fixture_capture AFTER INSERT ON logs FOR EACH ROW EXECUTE FUNCTION fixture_capture_audit();
INSERT INTO events VALUES('` + peerEvent + `','event'); INSERT INTO users VALUES('` + actorID + `','existing operator','unchanged-secret');
INSERT INTO contingent VALUES('` + teamA + `','` + peerEvent + `','before');
INSERT INTO participant_team VALUES('` + teamA + `','` + peerEvent + `','weight','` + teamA + `'),('` + teamB + `','` + peerEvent + `','weight','` + teamA + `');
INSERT INTO match_schedule VALUES('` + destinationID + `','` + peerEvent + `','weight',1,'match',2,NULL,NULL,NULL,NULL,NULL,'pending','{}',0,'` + actorID + `',2,2);
INSERT INTO match_schedule VALUES('` + peerGroup + `','` + peerEvent + `','weight',1,'match',1,'` + teamB + `','` + teamA + `',NULL,'` + destinationID + `','red','pending','{}',0,'` + actorID + `',1,1);`
	if _, err := conn.Exec(ctx, sql); err != nil {
		t.Fatal(err)
	}
	if err := PreparePeerScoring(ctx, conn, store.schema); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, "INSERT INTO log_service_peer_local_control(singleton,node_id,enabled) VALUES(true,$1,true)", peerOrigin); err != nil {
		t.Fatal(err)
	}
	for _, record := range []struct {
		kind, id string
		arena    int
	}{{"match_schedule", peerGroup, 1}, {"match_schedule", destinationID, 2}, {"contingent", teamA, 0}} {
		if _, err := conn.Exec(ctx, "INSERT INTO log_service_peer_bindings VALUES($1,$2,$3,$4)", record.kind, record.id, peerEvent, record.arena); err != nil {
			t.Fatal(err)
		}
		scopes := []string{"planning"}
		if record.kind == "match_schedule" {
			scopes = append(scopes, "execution")
		}
		for _, scope := range scopes {
			owner := peerOrigin
			version := 0
			if record.id == peerGroup && scope == "execution" || record.kind == "contingent" {
				owner = peerEvent
			}
			if record.id == destinationID && scope == "execution" {
				version = 7
			}
			if _, err := conn.Exec(ctx, "INSERT INTO log_service_peer_ownership(event_id,entity_kind,entity_id,ownership_scope,arena,owner_node_id,authority_epoch,record_version) VALUES($1,$2,$3,$4,$5,$6,1,$7)", peerEvent, record.kind, record.id, scope, record.arena, owner, version); err != nil {
				t.Fatal(err)
			}
			if _, err := conn.Exec(ctx, "INSERT INTO log_service_peer_local_grants VALUES($1,$2,$3,$4,1)", record.kind, record.id, scope, owner); err != nil {
				t.Fatal(err)
			}
		}
	}
	return store, ctx
}

// finishGroup creates a source-authorized result without a target-arena corner mutation.
func finishGroup(t *testing.T) domain.Group {
	g := incomingGroup(t)
	g.Changes[0].Fields = map[string]json.RawMessage{"status": json.RawMessage(`"finished"`), "winner": json.RawMessage(`"` + teamA + `"`), "updated_by": json.RawMessage(`"` + actorID + `"`), "updated_at": json.RawMessage(`1`), "properties": json.RawMessage(`{"red":{"status":"pending","score":{"total":0,"properties":{}},"winner_status":{"status":"loser","remarks":null}},"blue":{"status":"pending","score":{"total":10,"properties":{"password":"do-not-audit"}},"winner_status":{"status":"winner","remarks":"score"}}}`)}
	sealIncoming(t, &g)
	return g
}

// TestPeerApplyAtomicProjectionReplayAndNoEcho verifies a foreign arena result and derived slot commit together.
func TestPeerApplyAtomicProjectionReplayAndNoEcho(t *testing.T) {
	store, ctx := scoringApplyFixture(t)
	g := finishGroup(t)
	r, err := store.Apply(ctx, g)
	if err != nil {
		t.Fatal(err)
	}
	var corner string
	var version int
	if err := store.pool.QueryRow(ctx, "SELECT red_corner FROM match_schedule WHERE id=$1", destinationID).Scan(&corner); err != nil || corner != teamA {
		t.Fatal("cross-arena projection missing")
	}
	if err := store.pool.QueryRow(ctx, "SELECT record_version FROM log_service_peer_ownership WHERE entity_id=$1 AND ownership_scope='execution'", destinationID).Scan(&version); err != nil || version != 7 {
		t.Fatal("projection claimed target execution ownership")
	}
	var count int
	if err := store.pool.QueryRow(ctx, "SELECT count(*) FROM logs").Scan(&count); err != nil || count != 2 {
		t.Fatal("root/projection audit missing")
	}
	var leaked bool
	if err := store.pool.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM logs WHERE data::text LIKE '%do-not-audit%')").Scan(&leaked); err != nil || leaked {
		t.Fatal("audit redaction failed")
	}
	if err := store.pool.QueryRow(ctx, "SELECT count(*) FROM log_service_peer_local_groups").Scan(&count); err != nil || count != 0 {
		t.Fatal("received change became a new originating event")
	}
	retry, err := store.Apply(ctx, g)
	if err != nil || retry != r {
		t.Fatal("receipt replay did not return committed truth")
	}
	if err := store.pool.QueryRow(ctx, "SELECT count(*) FROM logs").Scan(&count); err != nil || count != 2 {
		t.Fatal("replay repeated audit effects")
	}
	legacy, err := store.Next(ctx)
	if err != nil || len(legacy.Changes) != 2 {
		t.Fatal("replica effects were not available for existing direct DB integrations")
	}
}

// TestPeerApplyRollbackAndMissingIdentity rejects a multi-row failure without receipts, versions or partial results.
func TestPeerApplyRollbackAndMissingIdentity(t *testing.T) {
	store, ctx := scoringApplyFixture(t)
	g := finishGroup(t)
	g.Changes = append(g.Changes, domain.Change{ID: destinationID, Entity: domain.Entity{Kind: "contingent", ID: teamA}, Scope: domain.Planning, Operation: domain.Patch, Version: domain.Version{OwnerNodeID: peerEvent, Epoch: 1, Expected: 0, Result: 1}, Fields: map[string]json.RawMessage{"name": json.RawMessage(`"forbidden"`)}})
	sealIncoming(t, &g)
	if _, err := store.Apply(ctx, g); err == nil {
		t.Fatal("invalid second effect accepted")
	}
	var count int
	if err := store.pool.QueryRow(ctx, "SELECT (SELECT count(*) FROM logs)+(SELECT count(*) FROM log_service_peer_apply_receipts)+(SELECT count(*) FROM log_service_peer_apply_context)").Scan(&count); err != nil || count != 0 {
		t.Fatal("failed application left committed metadata")
	}
	var status string
	if err := store.pool.QueryRow(ctx, "SELECT status FROM match_schedule WHERE id=$1", peerGroup).Scan(&status); err != nil || status != "pending" {
		t.Fatal("failed group partially changed data")
	}
	g = finishGroup(t)
	g.Changes[0].Fields["updated_by"] = json.RawMessage(`"` + destinationID + `"`)
	sealIncoming(t, &g)
	if _, err := store.Apply(ctx, g); err == nil {
		t.Fatal("missing operator identity was accepted")
	}
	if err := store.pool.QueryRow(ctx, "SELECT count(*) FROM users").Scan(&count); err != nil || count != 1 {
		t.Fatal("peer payload created an account")
	}
}

// TestPeerLocalFinishUsesTheSameProjection proves local completion advances another arena without a second origin event.
func TestPeerLocalFinishUsesTheSameProjection(t *testing.T) {
	store, ctx := scoringApplyFixture(t)
	if _, err := store.pool.Exec(ctx, "UPDATE log_service_peer_local_control SET node_id=$1", peerEvent); err != nil {
		t.Fatal(err)
	}
	tx, err := store.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer rollback(tx)
	if _, err := tx.Exec(ctx, "SELECT set_config('log_service.peer_intent','execution',true)"); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "UPDATE match_schedule SET winner=$1,status='finished' WHERE id=$2", teamA, peerGroup); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "INSERT INTO logs(id,operation,status,data,reference_table,reference_column,reference_value,created_at,increment,processed) VALUES($1,'update','success','{}','match_schedule','id',$2,0,1,false)", actorID, peerGroup); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	g, err := store.NextLocal(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(g.Changes) != 1 || g.Changes[0].Entity.ID != peerGroup {
		t.Fatal("local projection was independently originated")
	}
	var corner string
	if err := store.pool.QueryRow(ctx, "SELECT red_corner FROM match_schedule WHERE id=$1", destinationID).Scan(&corner); err != nil || corner != teamA {
		t.Fatal("local cross-arena progression missing")
	}
}

// TestPeerApplicationReconcilesLostCompletion releases forwarding using committed scoring truth after a crash.
func TestPeerApplicationReconcilesLostCompletion(t *testing.T) {
	ledger, ctx, actor := incomingFixture(t)
	source, _ := scoringApplyFixture(t)
	if _, err := ledger.pool.Exec(ctx, "UPDATE log_service_peer_inbound_grants SET scopes=$1", `[{"event_id":"`+peerEvent+`","all_arenas":true}]`); err != nil {
		t.Fatal(err)
	}
	g := finishGroup(t)
	if _, err := ledger.Accept(ctx, actor, g); err != nil {
		t.Fatal(err)
	}
	claim, err := ledger.ClaimApplication(ctx)
	if err != nil || claim == nil {
		t.Fatal("application claim missing")
	}
	if _, err := source.Apply(ctx, g); err != nil {
		t.Fatal(err)
	}
	// Drop the service completion acknowledgment and pretend its execution lease already expired.
	if _, err := ledger.pool.Exec(ctx, "UPDATE log_service_peer_applications SET lease_expires_at=clock_timestamp()-interval '1 second'"); err != nil {
		t.Fatal(err)
	}
	worker := app.Application{Ledger: ledger, Scoring: source}
	if err := worker.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	var state string
	if err := ledger.pool.QueryRow(ctx, "SELECT state FROM log_service_peer_applications").Scan(&state); err != nil || state != "applied" {
		t.Fatal("committed receipt was abandoned after lease loss")
	}
	if err := ledger.pool.QueryRow(ctx, "SELECT state FROM log_service_peer_forwarding").Scan(&state); err != nil || state != "queued" {
		t.Fatal("forwarding was not released after receipt reconciliation")
	}
	if err := ledger.FailApplication(ctx, *claim, app.ApplyFailure{State: domain.Received, Code: "TEMPORARY_STORAGE_ERROR"}); err == nil {
		t.Fatal("stale worker could downgrade completed state")
	}
}

// TestPeerApplyScheduleNumberSwap preserves immediate uniqueness while atomically rearranging owned numbers.
func TestPeerApplyScheduleNumberSwap(t *testing.T) {
	source, ctx := scoringApplyFixture(t)
	if _, err := source.pool.Exec(ctx, "UPDATE log_service_peer_ownership SET owner_node_id=$1 WHERE ownership_scope='planning' AND entity_kind='match_schedule'", peerEvent); err != nil {
		t.Fatal(err)
	}
	g := incomingGroup(t)
	g.Changes[0].Scope = domain.Planning
	g.Changes[0].Fields = map[string]json.RawMessage{"schedule_number": json.RawMessage(`2`), "bracket_number": json.RawMessage(`2`)}
	second := g.Changes[0]
	second.ID = destinationID
	second.Entity.ID = destinationID
	second.Arena = 2
	second.Fields = map[string]json.RawMessage{"schedule_number": json.RawMessage(`1`), "bracket_number": json.RawMessage(`1`)}
	g.Changes = append(g.Changes, second)
	sealIncoming(t, &g)
	if _, err := source.Apply(ctx, g); err != nil {
		t.Fatal(err)
	}
	var number, bracket int
	if err := source.pool.QueryRow(ctx, "SELECT schedule_number,bracket_number FROM match_schedule WHERE id=$1", peerGroup).Scan(&number, &bracket); err != nil || number != 2 || bracket != 2 {
		t.Fatal("schedule rearrangement did not persist final values")
	}
	if err := source.pool.QueryRow(ctx, "SELECT schedule_number,bracket_number FROM match_schedule WHERE id=$1", destinationID).Scan(&number, &bracket); err != nil || number != 1 || bracket != 1 {
		t.Fatal("schedule rearrangement left staged values")
	}
}

// TestPeerApplicationWaitsWithoutSpendingAttempts applies a predecessor first and projects a later no-winner correction.
func TestPeerApplicationWaitsWithoutSpendingAttempts(t *testing.T) {
	ledger, ctx, actor := incomingFixture(t)
	source, _ := scoringApplyFixture(t)
	if _, err := ledger.pool.Exec(ctx, "UPDATE log_service_peer_inbound_grants SET scopes=$1", `[{"event_id":"`+peerEvent+`","all_arenas":true}]`); err != nil {
		t.Fatal(err)
	}
	second := finishGroup(t)
	second.ID = destinationID
	second.Sequence = 2
	second.OriginTransactionID = "pg:correction"
	second.Changes[0].ID = teamB
	second.Changes[0].Version.Expected = 1
	second.Changes[0].Version.Result = 2
	second.Changes[0].Fields["winner"] = json.RawMessage(`null`)
	sealIncoming(t, &second)
	if _, err := ledger.Accept(ctx, actor, second); err != nil {
		t.Fatal(err)
	}
	worker := app.Application{Ledger: ledger, Scoring: source}
	if err := worker.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	var state string
	var count int
	if err := ledger.pool.QueryRow(ctx, "SELECT state,attempt_count FROM log_service_peer_applications").Scan(&state, &count); err != nil || state != string(domain.Waiting) || count != 0 {
		t.Fatal("predecessor wait spent an execution attempt")
	}
	if _, err := ledger.Accept(ctx, actor, finishGroup(t)); err != nil {
		t.Fatal(err)
	}
	if err := worker.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := ledger.pool.Exec(ctx, "UPDATE log_service_peer_applications SET next_attempt_at=clock_timestamp()"); err != nil {
		t.Fatal(err)
	}
	if err := worker.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	var corner *string
	if err := source.pool.QueryRow(ctx, "SELECT red_corner FROM match_schedule WHERE id=$1", destinationID).Scan(&corner); err != nil || corner != nil {
		t.Fatal("no-winner correction did not clear derived corner")
	}
	if err := ledger.pool.QueryRow(ctx, "SELECT attempt_count FROM log_service_peer_applications WHERE group_id=$1", second.ID).Scan(&count); err != nil || count != 1 {
		t.Fatal("successful retry counted dependency waiting as failure")
	}
}

// TestPeerApplicationExhaustedAmbiguousCommitStillReconciles gives committed scoring truth precedence over retry budget.
func TestPeerApplicationExhaustedAmbiguousCommitStillReconciles(t *testing.T) {
	ledger, ctx, actor := incomingFixture(t)
	source, _ := scoringApplyFixture(t)
	g := incomingGroup(t)
	if _, err := ledger.Accept(ctx, actor, g); err != nil {
		t.Fatal(err)
	}
	for attempt := 1; attempt <= 3; attempt++ {
		claim, err := ledger.ClaimApplication(ctx)
		if err != nil || claim == nil {
			t.Fatal("retry claim missing")
		}
		if attempt == 3 {
			if _, err := source.Apply(ctx, g); err != nil {
				t.Fatal(err)
			}
		}
		if err := ledger.FailApplication(ctx, *claim, app.ApplyFailure{State: domain.Received, Code: "TEMPORARY_STORAGE_ERROR"}); err != nil {
			t.Fatal(err)
		}
		if _, err := ledger.pool.Exec(ctx, "UPDATE log_service_peer_applications SET next_attempt_at=clock_timestamp()"); err != nil {
			t.Fatal(err)
		}
	}
	var state string
	var count int
	if err := ledger.pool.QueryRow(ctx, "SELECT state,attempt_count FROM log_service_peer_applications").Scan(&state, &count); err != nil || state != string(domain.NeedsAttention) || count != 3 {
		t.Fatal("three execution failures were not capped")
	}
	if claim, err := ledger.ClaimApplication(ctx); err != nil || claim != nil {
		t.Fatal("exhausted group ran a fourth execution")
	}
	worker := app.Application{Ledger: ledger, Scoring: source}
	if err := worker.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	if err := ledger.pool.QueryRow(ctx, "SELECT state,attempt_count FROM log_service_peer_applications").Scan(&state, &count); err != nil || state != string(domain.Applied) || count != 3 {
		t.Fatal("committed third attempt was abandoned")
	}
	if err := source.pool.QueryRow(ctx, "SELECT count(*) FROM logs").Scan(&count); err != nil || count != 1 {
		t.Fatal("ambiguous success was reapplied")
	}
}

// TestPeerApplyTombstonePreventsResurrection preserves deletion authority and rejects a later patch to a deleted record.
func TestPeerApplyTombstonePreventsResurrection(t *testing.T) {
	source, ctx := scoringApplyFixture(t)
	id := "01M80TQZZWD6H6T8Q3KF7XHY37"
	if _, err := source.pool.Exec(ctx, "UPDATE log_service_peer_local_control SET enabled=false"); err != nil {
		t.Fatal(err)
	}
	if _, err := source.pool.Exec(ctx, "INSERT INTO contingent VALUES($1,$2,'unused')", id, peerEvent); err != nil {
		t.Fatal(err)
	}
	if _, err := source.pool.Exec(ctx, "UPDATE log_service_peer_local_control SET enabled=true"); err != nil {
		t.Fatal(err)
	}
	if _, err := source.pool.Exec(ctx, "INSERT INTO log_service_peer_bindings VALUES('contingent',$1,$2,0)", id, peerEvent); err != nil {
		t.Fatal(err)
	}
	if _, err := source.pool.Exec(ctx, "INSERT INTO log_service_peer_ownership VALUES($1,'contingent',$2,'planning',0,$3,1,0,false)", peerEvent, id, peerEvent); err != nil {
		t.Fatal(err)
	}
	g := incomingGroup(t)
	g.Changes[0].Entity = domain.Entity{Kind: "contingent", ID: id}
	g.Changes[0].Scope = domain.Planning
	g.Changes[0].Arena = 0
	g.Changes[0].Operation = domain.Delete
	g.Changes[0].Fields = nil
	sealIncoming(t, &g)
	if _, err := source.Apply(ctx, g); err != nil {
		t.Fatal(err)
	}
	g.ID = id
	g.Sequence = 2
	g.OriginTransactionID = "pg:resurrect"
	g.Changes[0].Version.Expected = 1
	g.Changes[0].Version.Result = 2
	g.Changes[0].Operation = domain.Patch
	g.Changes[0].Fields = map[string]json.RawMessage{"events_id": json.RawMessage(`"` + peerEvent + `"`), "name": json.RawMessage(`"recreated"`)}
	sealIncoming(t, &g)
	if _, err := source.Apply(ctx, g); err == nil {
		t.Fatal("tombstone was resurrected")
	}
	var deleted bool
	if err := source.pool.QueryRow(ctx, "SELECT deleted FROM log_service_peer_ownership WHERE entity_id=$1", id).Scan(&deleted); err != nil || !deleted {
		t.Fatal("tombstone metadata lost")
	}
}

// TestPeerApplyCreatesFullRowsInDependencyOrder materializes only complete, preauthorized new records.
func TestPeerApplyCreatesFullRowsInDependencyOrder(t *testing.T) {
	source, ctx := scoringApplyFixture(t)
	parent, child := "01M80TQZZWD6H6T8Q3KF7XHY37", "01M80TQZZWD6H6T8Q3KF7XHY38"
	for kind, id := range map[string]string{"contingent": parent, "participant_team": child} {
		if _, err := source.pool.Exec(ctx, "INSERT INTO log_service_peer_bindings VALUES($1,$2,$3,0)", kind, id, peerEvent); err != nil {
			t.Fatal(err)
		}
		if _, err := source.pool.Exec(ctx, "INSERT INTO log_service_peer_ownership VALUES($1,$2,$3,'planning',0,$4,1,0,false)", peerEvent, kind, id, peerEvent); err != nil {
			t.Fatal(err)
		}
	}
	g := incomingGroup(t)
	version := domain.Version{OwnerNodeID: peerEvent, Epoch: 1, Expected: 0, Result: 1}
	g.Changes = []domain.Change{
		{ID: child, Entity: domain.Entity{Kind: "participant_team", ID: child}, Scope: domain.Planning, Version: version, Operation: domain.Patch, Fields: map[string]json.RawMessage{"events_id": json.RawMessage(`"` + peerEvent + `"`), "weight_id": json.RawMessage(`"weight"`), "contingent_id": json.RawMessage(`"` + parent + `"`)}},
		{ID: parent, Entity: domain.Entity{Kind: "contingent", ID: parent}, Scope: domain.Planning, Version: version, Operation: domain.Patch, Fields: map[string]json.RawMessage{"events_id": json.RawMessage(`"` + peerEvent + `"`), "name": json.RawMessage(`"new"`)}},
	}
	sealIncoming(t, &g)
	if _, err := source.Apply(ctx, g); err != nil {
		t.Fatal(err)
	}
	var id string
	if err := source.pool.QueryRow(ctx, "SELECT contingent_id FROM participant_team WHERE id=$1", child).Scan(&id); err != nil || id != parent {
		t.Fatal("parent/child creation did not persist atomically")
	}
}

// TestPeerApplyRejectsUnplannedBusinessSideEffects prevents secondary triggers from becoming new peer events.
func TestPeerApplyRejectsUnplannedBusinessSideEffects(t *testing.T) {
	source, ctx := scoringApplyFixture(t)
	if _, err := source.pool.Exec(ctx, `CREATE FUNCTION fixture_side_effect() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN UPDATE contingent SET name='unplanned'; RETURN NEW; END $$;
CREATE TRIGGER fixture_side_effect AFTER UPDATE ON match_schedule FOR EACH ROW EXECUTE FUNCTION fixture_side_effect()`); err != nil {
		t.Fatal(err)
	}
	if _, err := source.Apply(ctx, finishGroup(t)); err == nil {
		t.Fatal("unpermitted secondary business write was accepted")
	}
	var count int
	if err := source.pool.QueryRow(ctx, "SELECT (SELECT count(*) FROM log_service_peer_local_groups)+(SELECT count(*) FROM log_service_peer_apply_receipts)").Scan(&count); err != nil || count != 0 {
		t.Fatal("secondary write escaped transaction rollback")
	}
}

// TestPeerApplicationRequiresMatchingIdentityAndCompleteStreams rejects unsafe filtered origins before claiming work.
func TestPeerApplicationRequiresMatchingIdentityAndCompleteStreams(t *testing.T) {
	ledger, ctx, _ := incomingFixture(t)
	source, _ := scoringApplyFixture(t)
	if err := ledger.PeerApplicationStreamsReady(ctx); err == nil {
		t.Fatal("filtered route was mistaken for a complete origin stream")
	}
	if _, err := ledger.pool.Exec(ctx, "UPDATE log_service_peer_inbound_grants SET scopes=$1", `[{"event_id":"`+peerEvent+`","all_arenas":true}]`); err != nil {
		t.Fatal(err)
	}
	if err := ledger.PeerApplicationStreamsReady(ctx); err != nil {
		t.Fatal(err)
	}
	if err := source.PeerApplicationReady(ctx, peerOrigin); err != nil {
		t.Fatal(err)
	}
	if err := source.PeerApplicationReady(ctx, peerEvent); err == nil {
		t.Fatal("another scoring installation accepted the inbox identity")
	}
	if err := ledger.verifyApplicationIdentity(ctx, peerEvent); err == nil {
		t.Fatal("another service installation accepted the inbox identity")
	}
}

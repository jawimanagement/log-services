package postgres

import (
	"context"
	"errors"
	"strconv"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	configapp "github.com/jawimanagement/log-services/internal/application/peerconfig"
	app "github.com/jawimanagement/log-services/internal/application/peersync"
	domain "github.com/jawimanagement/log-services/internal/domain/peersync"
)

const provisionReceiver = "01M80TQZZWD6H6T8Q3KF7XHY3A"
const provisionAthlete = "01M80TQZZWD6H6T8Q3KF7XHY3B"
const provisionEvent = "01M80TQZZWD6H6T8Q3KF7XHY3C"
const provisionContingent = "01M80TQZZWD6H6T8Q3KF7XHY3D"
const provisionMatch = "01M80TQZZWD6H6T8Q3KF7XHY3E"
const provisionScore = "01M80TQZZWD6H6T8Q3KF7XHY3F"

// provisionProperties is a valid pending match payload accepted by receiver-side value validation.
const provisionProperties = `{"red":{"status":"pending","score":{"total":0,"properties":{}},"winner_status":{"status":"pending","remarks":null}},"blue":{"status":"pending","score":{"total":0,"properties":{}},"winner_status":{"status":"pending","remarks":null}}}`

// provisionFixture builds guarded scoring storage with catalog, event, planning and execution tables only.
// Columns are a subset of the reviewed field policy so every inserted value has an ownership scope.
func provisionFixture(t *testing.T, node string) (*Store, *AuthorityRegistry, context.Context) {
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
	if _, err := conn.Exec(ctx, `CREATE TABLE events(id text PRIMARY KEY,name text NOT NULL);
CREATE TABLE athletes(id text PRIMARY KEY,name text NOT NULL);
CREATE TABLE contingent(id text PRIMARY KEY,events_id text NOT NULL REFERENCES events(id),name text NOT NULL);
CREATE TABLE match_schedule(id text PRIMARY KEY,events_id text NOT NULL REFERENCES events(id),arena integer,status text NOT NULL,properties jsonb NOT NULL,updated_at double precision NOT NULL DEFAULT 0);
CREATE TABLE scores(id text PRIMARY KEY,match_schedule_id text NOT NULL REFERENCES match_schedule(id),score integer NOT NULL);
CREATE TABLE logs(id text PRIMARY KEY,operation text,status text,message text,data jsonb,reference_table text,reference_column text,reference_value text,created_at double precision,increment integer,processed boolean);
CREATE TABLE log_service_source_changes(log_id text PRIMARY KEY,sequence bigint GENERATED ALWAYS AS IDENTITY,source_transaction text,reference_table text,reference_value text,row_data jsonb,dependencies jsonb DEFAULT '[]',captured boolean DEFAULT false);
CREATE FUNCTION fixture_capture_audit() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
 INSERT INTO log_service_source_changes(log_id,source_transaction,reference_table,reference_value) VALUES(NEW.id,pg_current_xact_id()::text,NEW.reference_table,NEW.reference_value); RETURN NEW; END $$;
CREATE TRIGGER fixture_capture AFTER INSERT ON logs FOR EACH ROW EXECUTE FUNCTION fixture_capture_audit();`); err != nil {
		t.Fatal(err)
	}
	if err := PreparePeerScoring(ctx, conn, store.schema); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, "INSERT INTO log_service_peer_local_control(singleton,node_id,enabled) VALUES(true,$1,true)", node); err != nil {
		t.Fatal(err)
	}
	// The adapter shares the disposable store's pool; production opens its own bounded scoring pool.
	return store, &AuthorityRegistry{pool: store.pool, schema: store.schema}, ctx
}

// provisionWrite runs one audited local business statement in the given ownership intent.
func provisionWrite(ctx context.Context, store *Store, intent, kind, id, statement string) error {
	tx, err := store.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer rollback(tx)
	if _, err := tx.Exec(ctx, "SELECT set_config('log_service.peer_intent',$1,true)", intent); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, statement); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, "INSERT INTO log_service_source_changes(log_id,source_transaction,reference_table,reference_value) VALUES(log_service_peer_random_id(),pg_current_xact_id()::text,$1,$2)", kind, id); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// sqlState extracts a PostgreSQL error category for assertions without matching server text.
func sqlState(err error) string {
	var pg *pgconn.PgError
	if errors.As(err, &pg) {
		return pg.Code
	}
	return ""
}

// assignCatalog records the first shared catalog owner through the management adapter.
func assignCatalog(t *testing.T, ctx context.Context, registry *AuthorityRegistry, owner string) {
	t.Helper()
	entry := domain.Authority{ScopeID: domain.CatalogScopeID, Scope: domain.Planning, OwnerNodeID: owner, Epoch: 1, Origin: domain.ConfiguredAuthority}
	if err := registry.AssignPlanningAuthority(ctx, entry, actorID); err != nil {
		t.Fatal(err)
	}
}

// writerScenario creates catalog, event, planning and execution records on the catalog owner and returns
// the sealed groups in capture order: athlete, event, contingent, match, score.
func writerScenario(t *testing.T) []domain.Group {
	t.Helper()
	writer, registry, ctx := provisionFixture(t, peerOrigin)
	assignCatalog(t, ctx, registry, peerOrigin)
	writes := []struct{ intent, kind, id, sql string }{
		{"planning", "athletes", provisionAthlete, "INSERT INTO athletes VALUES('" + provisionAthlete + "','Athlete')"},
		{"planning", "events", provisionEvent, "INSERT INTO events VALUES('" + provisionEvent + "','Event')"},
		{"planning", "contingent", provisionContingent, "INSERT INTO contingent VALUES('" + provisionContingent + "','" + provisionEvent + "','Team')"},
		{"planning", "match_schedule", provisionMatch, "INSERT INTO match_schedule VALUES('" + provisionMatch + "','" + provisionEvent + "',2,'pending','" + provisionProperties + "',0)"},
		{"execution", "scores", provisionScore, "INSERT INTO scores VALUES('" + provisionScore + "','" + provisionMatch + "',3)"},
	}
	for _, write := range writes {
		if err := provisionWrite(ctx, writer, write.intent, write.kind, write.id, write.sql); err != nil {
			t.Fatalf("%s creation: %v", write.kind, err)
		}
	}
	byKind := map[string]domain.Group{}
	for {
		g, err := writer.NextLocal(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if g.ID == "" {
			break
		}
		if err := g.Validate(); err != nil {
			t.Fatal(err)
		}
		byKind[g.Changes[0].Entity.Kind] = g
		if err := writer.MarkLocalCaptured(ctx, g); err != nil {
			t.Fatal(err)
		}
	}
	// Capture order follows per-stream sequences; return groups in creation order for readable assertions.
	groups := []domain.Group{}
	for _, write := range writes {
		g, ok := byKind[write.kind]
		if !ok {
			t.Fatalf("no sealed group for %s", write.kind)
		}
		groups = append(groups, g)
	}
	return groups
}

// TestProvisionLocalCreatesAuthorizedRecords derives bindings, version-0 owners and local grants on insert.
func TestProvisionLocalCreatesAuthorizedRecords(t *testing.T) {
	store, registry, ctx := provisionFixture(t, peerOrigin)
	err := provisionWrite(ctx, store, "planning", "athletes", provisionAthlete, "INSERT INTO athletes VALUES('"+provisionAthlete+"','Athlete')")
	if sqlState(err) != "42704" {
		t.Fatalf("catalog record created without a registry owner: %v", err)
	}
	assignCatalog(t, ctx, registry, peerOrigin)
	if err := provisionWrite(ctx, store, "planning", "athletes", provisionAthlete, "INSERT INTO athletes VALUES('"+provisionAthlete+"','Athlete')"); err != nil {
		t.Fatal(err)
	}
	var scope string
	var arena, version int
	if err := store.pool.QueryRow(ctx, "SELECT b.event_id,b.arena,o.record_version FROM log_service_peer_bindings b JOIN log_service_peer_ownership o ON o.entity_kind=b.entity_kind AND o.entity_id=b.entity_id JOIN log_service_peer_local_grants g ON g.entity_kind=b.entity_kind AND g.entity_id=b.entity_id WHERE b.entity_id=$1", provisionAthlete).Scan(&scope, &arena, &version); err != nil {
		t.Fatal(err)
	}
	if scope != domain.CatalogScopeID || arena != 0 || version != 1 {
		t.Fatalf("catalog binding scope=%s arena=%d version=%d", scope, arena, version)
	}
	if err := provisionWrite(ctx, store, "planning", "events", provisionEvent, "INSERT INTO events VALUES('"+provisionEvent+"','Event')"); err != nil {
		t.Fatal(err)
	}
	var origin string
	if err := store.pool.QueryRow(ctx, "SELECT origin FROM log_service_peer_authorities WHERE scope_id=$1 AND ownership_scope='planning'", provisionEvent).Scan(&origin); err != nil || origin != "derived" {
		t.Fatal("event creation did not derive its planning authority")
	}
	if err := provisionWrite(ctx, store, "planning", "match_schedule", provisionMatch, "INSERT INTO match_schedule VALUES('"+provisionMatch+"','"+provisionEvent+"',2,'pending','"+provisionProperties+"',0)"); err != nil {
		t.Fatal(err)
	}
	var owners int
	if err := store.pool.QueryRow(ctx, "SELECT count(*) FROM log_service_peer_ownership WHERE entity_id=$1 AND owner_node_id=$2 AND arena=2 AND authority_epoch=1", provisionMatch, peerOrigin).Scan(&owners); err != nil || owners != 2 {
		t.Fatal("undelegated arena execution did not default to the planning owner")
	}
	unassigned := "01M80TQZZWD6H6T8Q3KF7XHY3G"
	// An unassigned draw schedule (arena NULL) executes under the planning owner until assigned.
	if err := provisionWrite(ctx, store, "planning", "match_schedule", unassigned, "INSERT INTO match_schedule VALUES('"+unassigned+"','"+provisionEvent+"',NULL,'pending','{}',0)"); err != nil {
		t.Fatalf("unassigned-arena schedule was rejected: %v", err)
	}
	if err := store.pool.QueryRow(ctx, "SELECT count(*) FROM log_service_peer_ownership WHERE entity_id=$1 AND arena=0 AND owner_node_id=$2", unassigned, peerOrigin).Scan(&owners); err != nil || owners != 2 {
		t.Fatal("unassigned schedule did not get planning and undelegated execution ownership")
	}
	if err := provisionWrite(ctx, store, "planning", "match_schedule", unassigned, "UPDATE match_schedule SET updated_at=5 WHERE id='"+unassigned+"'"); err != nil {
		t.Fatalf("unassigned schedule could not be updated under the guard: %v", err)
	}
	// Provisioning runs before foreign keys, so an event without planning authority is reported as such.
	unknown := "01M80TQZZWD6H6T8Q3KF7XHY3H"
	err = provisionWrite(ctx, store, "planning", "contingent", provisionContingent, "INSERT INTO contingent VALUES('"+provisionContingent+"','"+unknown+"','Team')")
	if sqlState(err) != "42704" {
		t.Fatalf("record in an event without planning authority: %v", err)
	}
	var bindings int
	if err := store.pool.QueryRow(ctx, "SELECT count(*) FROM log_service_peer_bindings WHERE entity_id=$1", provisionContingent).Scan(&bindings); err != nil || bindings != 0 {
		t.Fatal("rejected creation left provisioning rows behind")
	}
	if _, err := store.pool.Exec(ctx, "SELECT log_service_peer_provision('athletes',$1,'{}'::jsonb,$2)", "01M80TQZZWD6H6T8Q3KF7XHY3J", "bad"); sqlState(err) != "42501" {
		t.Fatalf("non-canonical writer accepted: %v", err)
	}
}

// TestProvisionRejectsNonOwnerCreation keeps catalog and event creation with the designated catalog owner.
func TestProvisionRejectsNonOwnerCreation(t *testing.T) {
	store, registry, ctx := provisionFixture(t, peerOrigin)
	assignCatalog(t, ctx, registry, provisionReceiver)
	if err := provisionWrite(ctx, store, "planning", "athletes", provisionAthlete, "INSERT INTO athletes VALUES('"+provisionAthlete+"','Athlete')"); sqlState(err) != "42501" {
		t.Fatalf("non-owner created a shared catalog record: %v", err)
	}
	if err := provisionWrite(ctx, store, "planning", "events", provisionEvent, "INSERT INTO events VALUES('"+provisionEvent+"','Event')"); sqlState(err) != "42501" {
		t.Fatalf("non-owner created an event: %v", err)
	}
	var rows int
	if err := store.pool.QueryRow(ctx, "SELECT (SELECT count(*) FROM log_service_peer_bindings)+(SELECT count(*) FROM log_service_peer_authorities WHERE origin='derived')+(SELECT count(*) FROM athletes)+(SELECT count(*) FROM events)").Scan(&rows); err != nil || rows != 0 {
		t.Fatal("rejected creation committed provisioning or business rows")
	}
}

// TestProvisionIncomingUsesReceiverRegistry applies new records using only the receiver's own registry.
func TestProvisionIncomingUsesReceiverRegistry(t *testing.T) {
	groups := writerScenario(t)
	if groups[0].EventID != domain.CatalogScopeID || groups[1].EventID != provisionEvent {
		t.Fatal("catalog and event records did not use separate streams")
	}
	receiver, registry, ctx := provisionFixture(t, provisionReceiver)
	assignCatalog(t, ctx, registry, peerOrigin)
	for _, g := range groups {
		if _, err := receiver.Apply(ctx, g); err != nil {
			t.Fatalf("apply %s: %v", g.Changes[0].Entity.Kind, err)
		}
	}
	var execution string
	var grants int
	if err := receiver.pool.QueryRow(ctx, "SELECT owner_node_id FROM log_service_peer_ownership WHERE entity_id=$1 AND ownership_scope='execution'", provisionMatch).Scan(&execution); err != nil || execution != peerOrigin {
		t.Fatal("receiver derived a different execution owner")
	}
	if err := receiver.pool.QueryRow(ctx, "SELECT count(*) FROM log_service_peer_local_grants").Scan(&grants); err != nil || grants != 0 {
		t.Fatal("receiver granted itself authority over remote records")
	}
	var score, arena int
	if err := receiver.pool.QueryRow(ctx, "SELECT s.score,b.arena FROM scores s JOIN log_service_peer_bindings b ON b.entity_id=s.id WHERE s.id=$1", provisionScore).Scan(&score, &arena); err != nil || score != 3 || arena != 2 {
		t.Fatal("execution child did not inherit its match binding")
	}
	var derived int
	if err := receiver.pool.QueryRow(ctx, "SELECT count(*) FROM log_service_peer_authorities WHERE scope_id=$1 AND owner_node_id=$2 AND origin='derived'", provisionEvent, peerOrigin).Scan(&derived); err != nil || derived != 1 {
		t.Fatal("receiver did not derive the new event authority")
	}
	// A receiver write over a remote-owned record remains rejected by the existing local guard.
	if err := provisionWrite(ctx, receiver, "planning", "contingent", provisionContingent, "UPDATE contingent SET name='edited' WHERE id='"+provisionContingent+"'"); sqlState(err) != "42501" {
		t.Fatalf("receiver edited a remote-owned record: %v", err)
	}
}

// TestProvisionIncomingRegistryMismatchAndAbsence fails visibly rather than guessing owners.
func TestProvisionIncomingRegistryMismatchAndAbsence(t *testing.T) {
	groups := writerScenario(t)
	mismatched, registry, ctx := provisionFixture(t, provisionReceiver)
	assignCatalog(t, ctx, registry, provisionReceiver)
	for _, g := range groups[:2] {
		var failure *app.ApplyFailure
		if _, err := mismatched.Apply(ctx, g); !errors.As(err, &failure) || failure.State != domain.Conflict || failure.Code != "AUTHORITY_CONFLICT" {
			t.Fatalf("mismatched registry result for %s: %v", g.Changes[0].Entity.Kind, err)
		}
	}
	absent, _, _ := provisionFixture(t, provisionReceiver)
	var failure *app.ApplyFailure
	if _, err := absent.Apply(ctx, groups[0]); !errors.As(err, &failure) || failure.State != domain.NeedsAttention || failure.Code != "AUTHORITY_NOT_PROVISIONED" {
		t.Fatalf("missing registry result: %v", err)
	}
	var rows int
	if err := absent.pool.QueryRow(ctx, "SELECT (SELECT count(*) FROM log_service_peer_bindings)+(SELECT count(*) FROM athletes)+(SELECT count(*) FROM log_service_peer_apply_receipts)").Scan(&rows); err != nil || rows != 0 {
		t.Fatal("failed application committed partial provisioning")
	}
}

// TestAuthorityRegistryAssignment is create-only, validates events and exposes a stable fingerprint.
func TestAuthorityRegistryAssignment(t *testing.T) {
	store, registry, ctx := provisionFixture(t, peerOrigin)
	empty, err := registry.AuthorityFingerprint(ctx)
	if err != nil || empty != domain.AuthorityFingerprint(nil) {
		t.Fatal("empty registry fingerprint differs from the domain definition")
	}
	assignCatalog(t, ctx, registry, peerOrigin)
	entry := domain.Authority{ScopeID: domain.CatalogScopeID, Scope: domain.Planning, OwnerNodeID: provisionReceiver, Epoch: 1, Origin: domain.ConfiguredAuthority}
	var known *configapp.Error
	if err := registry.AssignPlanningAuthority(ctx, entry, actorID); !errors.As(err, &known) || known.Code != "AUTHORITY_ALREADY_ASSIGNED" {
		t.Fatalf("existing owner replaced without transfer: %v", err)
	}
	entry.ScopeID = provisionEvent
	if err := registry.AssignPlanningAuthority(ctx, entry, actorID); !errors.As(err, &known) || known.Code != "EVENT_NOT_FOUND" {
		t.Fatalf("authority assigned to a missing event: %v", err)
	}
	entry.Scope, entry.Arena = domain.Execution, 1
	if err := registry.AssignPlanningAuthority(ctx, entry, actorID); !errors.As(err, &known) || known.Status != 400 {
		t.Fatalf("execution delegation accepted outside transfer: %v", err)
	}
	// Simulate a pre-existing event from before peer mode; guards are briefly disabled for fixture setup only.
	for _, statement := range []string{"ALTER TABLE events DISABLE TRIGGER USER", "INSERT INTO events VALUES('" + provisionEvent + "','legacy')", "ALTER TABLE events ENABLE TRIGGER USER"} {
		if _, err := store.pool.Exec(ctx, statement); err != nil {
			t.Fatal(err)
		}
	}
	entry = domain.Authority{ScopeID: provisionEvent, Scope: domain.Planning, OwnerNodeID: provisionReceiver, Epoch: 1, Origin: domain.ConfiguredAuthority}
	if err := registry.AssignPlanningAuthority(ctx, entry, actorID); err != nil {
		t.Fatal(err)
	}
	view, err := registry.ReadAuthorities(ctx)
	if err != nil || !view.Installed || len(view.Entries) != 2 || view.Entries[0].ScopeID != domain.CatalogScopeID || len(view.Events) != 1 || view.Events[0].PlanningOwnerNodeID == nil || *view.Events[0].PlanningOwnerNodeID != provisionReceiver {
		t.Fatalf("registry view: %+v %v", view, err)
	}
	if view.Fingerprint == empty || view.Fingerprint != domain.AuthorityFingerprint([]domain.Authority{
		{ScopeID: domain.CatalogScopeID, Scope: domain.Planning, OwnerNodeID: peerOrigin, Epoch: 1, Origin: domain.ConfiguredAuthority},
		{ScopeID: provisionEvent, Scope: domain.Planning, OwnerNodeID: provisionReceiver, Epoch: 1, Origin: domain.ConfiguredAuthority},
	}) {
		t.Fatal("registry fingerprint does not match its configured rows")
	}
}

// nextGroups seals and acknowledges every pending local group of a writer, in capture order.
func nextGroups(t *testing.T, ctx context.Context, store *Store) []domain.Group {
	t.Helper()
	groups := []domain.Group{}
	for {
		g, err := store.NextLocal(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if g.ID == "" {
			return groups
		}
		if err := store.MarkLocalCaptured(ctx, g); err != nil {
			t.Fatal(err)
		}
		groups = append(groups, g)
	}
}

// TestExecutionTransferFencesArenaDelegation delegates arena 2 from the planning node to an arena node.
func TestExecutionTransferFencesArenaDelegation(t *testing.T) {
	central, centralRegistry, ctx := provisionFixture(t, peerOrigin)
	arena, arenaRegistry, _ := provisionFixture(t, provisionReceiver)
	for _, registry := range []*AuthorityRegistry{centralRegistry, arenaRegistry} {
		assignCatalog(t, ctx, registry, peerOrigin)
	}
	writes := []struct{ kind, id, sql string }{
		{"events", provisionEvent, "INSERT INTO events VALUES('" + provisionEvent + "','Event')"},
		{"match_schedule", provisionMatch, "INSERT INTO match_schedule VALUES('" + provisionMatch + "','" + provisionEvent + "',2,'pending','" + provisionProperties + "',0)"},
	}
	for _, write := range writes {
		if err := provisionWrite(ctx, central, "planning", write.kind, write.id, write.sql); err != nil {
			t.Fatal(err)
		}
	}
	for _, g := range nextGroups(t, ctx, central) {
		if _, err := arena.Apply(ctx, g); err != nil {
			t.Fatal(err)
		}
	}
	transfer := configapp.ExecutionTransfer{EventID: provisionEvent, Arena: 2, OwnerNodeID: provisionReceiver, ExpectedEpoch: 1}
	var known *configapp.Error
	if _, err := arenaRegistry.TransferExecution(ctx, transfer, provisionReceiver, actorID); !errors.As(err, &known) || known.Code != "FENCE_REQUIRED" {
		t.Fatalf("non-owner transferred without a fence: %v", err)
	}
	fenced, err := centralRegistry.TransferExecution(ctx, transfer, peerOrigin, actorID)
	if err != nil || fenced.Epoch != 2 || fenced.Moved != 1 || fenced.PreviousOwner != peerOrigin {
		t.Fatalf("owner transfer: %+v %v", fenced, err)
	}
	if _, err := centralRegistry.TransferExecution(ctx, transfer, peerOrigin, actorID); !errors.As(err, &known) || known.Code != "EPOCH_CHANGED" {
		t.Fatalf("repeated transfer: %v", err)
	}
	// The old owner is fenced: its execution writes fail locally.
	if err := provisionWrite(ctx, central, "execution", "match_schedule", provisionMatch, "UPDATE match_schedule SET status='running' WHERE id='"+provisionMatch+"'"); sqlState(err) != "42501" {
		t.Fatalf("fenced owner kept execution authority: %v", err)
	}
	// The planning node can no longer create matches in the delegated arena (stable topology).
	other := "01M80TQZZWD6H6T8Q3KF7XHY3M"
	if err := provisionWrite(ctx, central, "planning", "match_schedule", other, "INSERT INTO match_schedule VALUES('"+other+"','"+provisionEvent+"',2,'pending','"+provisionProperties+"',0)"); sqlState(err) != "42501" {
		t.Fatalf("planning node created a match in a delegated arena: %v", err)
	}
	ahead := fenced.FenceSequence + 1
	transfer.FenceSequence = &ahead
	if _, err := arenaRegistry.TransferExecution(ctx, transfer, provisionReceiver, actorID); !errors.As(err, &known) || known.Code != "FENCE_NOT_REACHED" {
		t.Fatalf("transfer before reaching the fence: %v", err)
	}
	transfer.FenceSequence = &fenced.FenceSequence
	if _, err := arenaRegistry.TransferExecution(ctx, transfer, provisionReceiver, actorID); err != nil {
		t.Fatal(err)
	}
	if err := provisionWrite(ctx, arena, "execution", "match_schedule", provisionMatch, "UPDATE match_schedule SET status='running' WHERE id='"+provisionMatch+"'"); err != nil {
		t.Fatalf("new owner cannot execute: %v", err)
	}
	if err := provisionWrite(ctx, arena, "execution", "scores", provisionScore, "INSERT INTO scores VALUES('"+provisionScore+"','"+provisionMatch+"',4)"); err != nil {
		t.Fatalf("new owner cannot create execution records: %v", err)
	}
	for _, g := range nextGroups(t, ctx, arena) {
		if g.Changes[0].Version.Epoch != 2 {
			t.Fatal("new owner wrote with the old epoch")
		}
		if _, err := central.Apply(ctx, g); err != nil {
			t.Fatalf("planning node rejected the delegated arena's change: %v", err)
		}
	}
	var status string
	if err := central.pool.QueryRow(ctx, "SELECT status FROM match_schedule WHERE id=$1", provisionMatch).Scan(&status); err != nil || status != "running" {
		t.Fatal("delegated execution did not reach the planning node")
	}
	left, err := centralRegistry.AuthorityFingerprint(ctx)
	if err != nil {
		t.Fatal(err)
	}
	right, err := arenaRegistry.AuthorityFingerprint(ctx)
	if err != nil || left != right {
		t.Fatal("registries differ after both installations transferred")
	}
}

// TestArenaAssignmentRebindsPendingSchedules assigns and moves unplayed schedules on every installation.
func TestArenaAssignmentRebindsPendingSchedules(t *testing.T) {
	central, centralRegistry, ctx := provisionFixture(t, peerOrigin)
	receiver, receiverRegistry, _ := provisionFixture(t, provisionReceiver)
	for _, registry := range []*AuthorityRegistry{centralRegistry, receiverRegistry} {
		assignCatalog(t, ctx, registry, peerOrigin)
	}
	sync := func() {
		for _, g := range nextGroups(t, ctx, central) {
			if _, err := receiver.Apply(ctx, g); err != nil {
				t.Fatalf("receiver rejected %s: %v", g.Changes[0].Entity.Kind, err)
			}
		}
	}
	binding := func(s *Store) (arena int, owners int) {
		if err := s.pool.QueryRow(ctx, "SELECT b.arena,(SELECT count(*) FROM log_service_peer_ownership o WHERE o.entity_id=b.entity_id AND o.arena=b.arena) FROM log_service_peer_bindings b WHERE b.entity_id=$1", provisionMatch).Scan(&arena, &owners); err != nil {
			t.Fatal(err)
		}
		return
	}
	move := func(arena string) error {
		return provisionWrite(ctx, central, "planning", "match_schedule", provisionMatch, "UPDATE match_schedule SET arena="+arena+" WHERE id='"+provisionMatch+"'")
	}
	for _, write := range []struct{ kind, id, sql string }{
		{"events", provisionEvent, "INSERT INTO events VALUES('" + provisionEvent + "','Event')"},
		{"match_schedule", provisionMatch, "INSERT INTO match_schedule VALUES('" + provisionMatch + "','" + provisionEvent + "',NULL,'pending','" + provisionProperties + "',0)"},
	} {
		if err := provisionWrite(ctx, central, "planning", write.kind, write.id, write.sql); err != nil {
			t.Fatal(err)
		}
	}
	sync()
	for _, arena := range []string{"2", "3"} {
		if err := move(arena); err != nil {
			t.Fatalf("assign arena %s: %v", arena, err)
		}
		sync()
		for _, s := range []*Store{central, receiver} {
			if got, owners := binding(s); strconv.Itoa(got) != arena || owners != 2 {
				t.Fatalf("binding arena=%d owners=%d, want arena %s", got, owners, arena)
			}
		}
	}
	// Delegate arena 2 elsewhere: the planning node can no longer move schedules into it.
	if _, err := centralRegistry.TransferExecution(ctx, configapp.ExecutionTransfer{EventID: provisionEvent, Arena: 2, OwnerNodeID: provisionReceiver, ExpectedEpoch: 1}, peerOrigin, actorID); err != nil {
		t.Fatal(err)
	}
	if err := move("2"); sqlState(err) != "42501" {
		t.Fatalf("schedule moved into a delegated arena: %v", err)
	}
	// A started schedule keeps its arena.
	if err := provisionWrite(ctx, central, "execution", "match_schedule", provisionMatch, "UPDATE match_schedule SET status='running' WHERE id='"+provisionMatch+"'"); err != nil {
		t.Fatal(err)
	}
	if err := move("1"); sqlState(err) != "42501" {
		t.Fatalf("running schedule moved arenas: %v", err)
	}
	if got, _ := binding(central); got != 3 {
		t.Fatal("refused moves changed the binding")
	}
}

// TestHighVolumeScheduleTransactionStaysAtomic seals a large draw-sized transaction as one group.
func TestHighVolumeScheduleTransactionStaysAtomic(t *testing.T) {
	central, centralRegistry, ctx := provisionFixture(t, peerOrigin)
	receiver, receiverRegistry, _ := provisionFixture(t, provisionReceiver)
	for _, registry := range []*AuthorityRegistry{centralRegistry, receiverRegistry} {
		assignCatalog(t, ctx, registry, peerOrigin)
	}
	if err := provisionWrite(ctx, central, "planning", "events", provisionEvent, "INSERT INTO events VALUES('"+provisionEvent+"','Event')"); err != nil {
		t.Fatal(err)
	}
	// Each schedule produces a planning and an execution change: 1500 schedules = 3000 changes.
	bulk := func(count int) error {
		tx, err := central.pool.Begin(ctx)
		if err != nil {
			return err
		}
		defer rollback(tx)
		statement := `INSERT INTO match_schedule SELECT log_service_peer_random_id(),$1,1,'pending',$2::jsonb,n FROM generate_series(1,$3) n`
		if _, err := tx.Exec(ctx, statement, provisionEvent, provisionProperties, count); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, "INSERT INTO log_service_source_changes(log_id,source_transaction,reference_table,reference_value) SELECT log_service_peer_random_id(),pg_current_xact_id()::text,'match_schedule',id FROM match_schedule"); err != nil {
			return err
		}
		return tx.Commit(ctx)
	}
	if err := bulk(2049); sqlState(err) != "54000" {
		t.Fatalf("transaction above 4096 changes was not refused: %v", err)
	}
	started := time.Now()
	if err := bulk(1500); err != nil {
		t.Fatal(err)
	}
	t.Logf("guarded write: %s", time.Since(started))
	started = time.Now()
	groups := nextGroups(t, ctx, central)
	t.Logf("sealing: %s", time.Since(started))
	started = time.Now()
	defer func() { t.Logf("receiver application: %s", time.Since(started)) }()
	if len(groups) != 2 || len(groups[1].Changes) != 3000 {
		t.Fatalf("expected one 3000-change group after the event, got %d groups", len(groups))
	}
	content, err := groups[1].CanonicalBytes()
	if err != nil || len(content) > domain.MaxGroupBytes {
		t.Fatalf("large group exceeds byte limit: %d %v", len(content), err)
	}
	t.Logf("3000-change group: %d canonical bytes", len(content))
	for _, g := range groups {
		if _, err := receiver.Apply(ctx, g); err != nil {
			t.Fatalf("receiver rejected the large group: %v", err)
		}
	}
	var count int
	if err := receiver.pool.QueryRow(ctx, "SELECT count(*) FROM match_schedule").Scan(&count); err != nil || count != 1500 {
		t.Fatalf("receiver applied %d schedules", count)
	}
}

// TestAppliedGroupsNotifyAfterCommitOnly sends metadata-only notifications for committed applications.
func TestAppliedGroupsNotifyAfterCommitOnly(t *testing.T) {
	groups := writerScenario(t)
	receiver, registry, ctx := provisionFixture(t, provisionReceiver)
	listener, err := pgx.ConnectConfig(ctx, receiver.pool.Config().ConnConfig.Copy())
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close(ctx)
	if _, err := listener.Exec(ctx, "LISTEN "+peerChangeChannel); err != nil {
		t.Fatal(err)
	}
	// Without a registry the first group fails and rolls back: no notification may be delivered.
	if _, err := receiver.Apply(ctx, groups[0]); err == nil {
		t.Fatal("application without registry succeeded")
	}
	assignCatalog(t, ctx, registry, peerOrigin)
	for _, g := range groups {
		if _, err := receiver.Apply(ctx, g); err != nil {
			t.Fatal(err)
		}
	}
	received := []string{}
	for range groups {
		waiting, cancel := context.WithTimeout(ctx, 5*time.Second)
		notification, err := listener.WaitForNotification(waiting)
		cancel()
		if err != nil {
			t.Fatalf("missing notification after %d: %v", len(received), err)
		}
		received = append(received, notification.Payload)
	}
	if received[0] != `{"events":["`+domain.CatalogScopeID+`"],"kinds":["athletes"]}` || received[4] != `{"events":["`+provisionEvent+`"],"kinds":["scores"]}` {
		t.Fatalf("unexpected notifications: %v", received)
	}
	waiting, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
	defer cancel()
	if extra, err := listener.WaitForNotification(waiting); err == nil {
		t.Fatalf("rolled-back application notified: %s", extra.Payload)
	}
}

package postgres

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"testing"

	app "github.com/jawimanagement/log-services/internal/application/peerconfig"
	domain "github.com/jawimanagement/log-services/internal/domain/peersync"
)

const activationPeer = "01M80TQZZWD6H6T8Q3KF7XHY3K"

// stubProbe answers identity probes as a recipient with the given registry fingerprint.
type stubProbe struct{ fingerprint *string }

func (p stubProbe) ProbeIdentity(context.Context, string, string) (app.Identity, error) {
	return app.Identity{Node: domain.Node{ID: activationPeer, Name: "recipient", Capabilities: []domain.Capability{domain.Centralized}}, ProtocolVersion: domain.ProtocolVersion, AuthorityFingerprint: *p.fingerprint}, nil
}

// activationFixture pairs a fresh service store with guarded scoring storage owned by the local node.
func activationFixture(t *testing.T) (*app.Service, *Store, *Store, *string, context.Context) {
	t.Helper()
	ledger, ctx := testStore(t)
	if _, err := ledger.Prepare(ctx, func() {}); err != nil {
		t.Fatal(err)
	}
	scoring, registry, _ := provisionFixture(t, peerOrigin)
	assignCatalog(t, ctx, registry, peerOrigin)
	if err := provisionWrite(ctx, scoring, "planning", "events", peerEvent, "INSERT INTO events VALUES('"+peerEvent+"','Event')"); err != nil {
		t.Fatal(err)
	}
	fingerprint, err := registry.AuthorityFingerprint(ctx)
	if err != nil {
		t.Fatal(err)
	}
	service := &app.Service{Store: ledger, Vault: peerVault(t), Probe: stubProbe{&fingerprint}, Authorities: registry, SourceID: peerOrigin, Flags: app.RuntimeFlags{AllowHTTP: true}}
	if _, err := service.SaveLocal(ctx, app.LocalSettings{Name: "Central", Capabilities: []domain.Capability{domain.Centralized, domain.Cloud}}, actorID); err != nil {
		t.Fatal(err)
	}
	return service, ledger, scoring, &fingerprint, ctx
}

// TestPeerActivationCreatesRoutesGrantsAndFeeds enables a verified peer atomically and reuses unchanged revisions.
func TestPeerActivationCreatesRoutesGrantsAndFeeds(t *testing.T) {
	service, ledger, scoring, fingerprint, ctx := activationFixture(t)
	token := activationPeer + "." + base64.RawURLEncoding.EncodeToString(bytes.Repeat([]byte{5}, 32))
	draft := app.PeerSettings{ID: activationPeer, Name: "Recipient", Capabilities: []domain.Capability{domain.Centralized}, Endpoint: "http://127.0.0.1:1",
		EventIDs: []string{peerEvent}, OriginNodeIDs: []string{peerOrigin, activationPeer}, Token: token}
	saved, err := service.SavePeer(ctx, draft, actorID)
	if err != nil {
		t.Fatal(err)
	}
	var known *app.Error
	activate := func(revision string, generation *uint64) (app.ActivationResult, error) {
		return service.ActivatePeer(ctx, activationPeer, app.ActivationRequest{RevisionID: revision, CloudGeneration: generation}, actorID)
	}
	if _, err := activate(saved.RevisionID, nil); !errors.As(err, &known) || known.Code != "CREDENTIALS_REQUIRED" {
		t.Fatalf("activation without incoming credential: %v", err)
	}
	if _, err := service.IssueCredential(ctx, activationPeer, actorID); err != nil {
		t.Fatal(err)
	}
	if _, err := activate(saved.RevisionID, nil); !errors.As(err, &known) || known.Code != "CATALOG_SCOPE_REQUIRED" {
		t.Fatalf("activation without catalog scope: %v", err)
	}
	draft.EventIDs = []string{domain.CatalogScopeID, peerEvent}
	draft.Token, draft.UseStoredToken, draft.BaseRevisionID = "", true, saved.RevisionID
	if saved, err = service.SavePeer(ctx, draft, actorID); err != nil {
		t.Fatal(err)
	}
	if _, err := scoring.pool.Exec(ctx, "UPDATE log_service_peer_local_control SET enabled=false"); err != nil {
		t.Fatal(err)
	}
	if _, err := activate(saved.RevisionID, nil); !errors.As(err, &known) || known.Code != "PEER_MODE_REQUIRED" {
		t.Fatalf("activation without peer mode: %v", err)
	}
	if _, err := scoring.pool.Exec(ctx, "UPDATE log_service_peer_local_control SET enabled=true"); err != nil {
		t.Fatal(err)
	}
	mismatched := *fingerprint
	*fingerprint = ""
	if _, err := activate(saved.RevisionID, nil); !errors.As(err, &known) || known.Code != "AUTHORITY_REGISTRY_MISMATCH" {
		t.Fatalf("activation with mismatched registry: %v", err)
	}
	*fingerprint = mismatched
	first, err := activate(saved.RevisionID, nil)
	if err != nil {
		t.Fatal(err)
	}
	if first.SubscriptionGeneration == nil || *first.SubscriptionGeneration != 1 || first.PullID != nil {
		t.Fatalf("cloud subscriber feed not provisioned: %+v", first)
	}
	var enabled, required bool
	var scopes int
	if err := ledger.pool.QueryRow(ctx, `SELECT p.enabled,jsonb_array_length(r.scopes),pr.snapshot_required FROM log_service_peers p JOIN log_service_peer_routes r ON r.peer_node_id=p.node_id AND r.enabled
 JOIN log_service_peer_progress pr ON pr.subscription_id=p.node_id AND pr.generation=1 WHERE p.node_id=$1`, activationPeer).Scan(&enabled, &scopes, &required); err != nil || !enabled || scopes != 2 || !required {
		t.Fatalf("activation state enabled=%v scopes=%d snapshot=%v err=%v", enabled, scopes, required, err)
	}
	if _, err := activate(saved.RevisionID, nil); !errors.As(err, &known) || known.Code != "PEER_NOT_ACTIVATABLE" {
		t.Fatalf("repeat activation: %v", err)
	}
	if err := service.PausePeer(ctx, activationPeer, actorID); err != nil {
		t.Fatal(err)
	}
	again, err := activate(saved.RevisionID, nil)
	if err != nil || again.RouteRevisionID != first.RouteRevisionID || again.GrantRevisionID != first.GrantRevisionID || *again.SubscriptionGeneration != 1 {
		t.Fatalf("unchanged reactivation replaced revisions: %+v %v", again, err)
	}
	// A cloud-capable recipient adds a pull for this centralized node; routes stay unchanged.
	if err := service.PausePeer(ctx, activationPeer, actorID); err != nil {
		t.Fatal(err)
	}
	draft.Capabilities, draft.BaseRevisionID = []domain.Capability{domain.Centralized, domain.Cloud}, saved.RevisionID
	if saved, err = service.SavePeer(ctx, draft, actorID); err != nil {
		t.Fatal(err)
	}
	if _, err := activate(saved.RevisionID, nil); !errors.As(err, &known) || known.Status != 400 {
		t.Fatalf("pull activation without generation: %v", err)
	}
	generation := uint64(3)
	pulled, err := activate(saved.RevisionID, &generation)
	if err != nil || pulled.PullID == nil || pulled.RouteRevisionID != first.RouteRevisionID {
		t.Fatalf("pull activation: %+v %v", pulled, err)
	}
	var subscription string
	if err := ledger.pool.QueryRow(ctx, "SELECT subscription_id FROM log_service_peer_pulls WHERE id=$1 AND generation=3 AND snapshot_required AND enabled", *pulled.PullID).Scan(&subscription); err != nil || subscription != peerOrigin {
		t.Fatal("pull did not target this node's cloud subscription with a baseline gate")
	}
	var audits int
	if err := ledger.pool.QueryRow(ctx, "SELECT count(*) FROM log_service_peer_config_audit WHERE action='peer_activated'").Scan(&audits); err != nil || audits != 3 {
		t.Fatalf("activation audits: %d %v", audits, err)
	}
	config, err := service.Read(ctx)
	if err != nil || !config.ActivationReady {
		t.Fatalf("installation prerequisites not reported ready: %+v %v", config.ActivationConcerns, err)
	}
}

// TestPeerModeAdoptionAndEnable binds existing rows deterministically and enables guards only when complete.
func TestPeerModeAdoptionAndEnable(t *testing.T) {
	seed := func() (*Store, *AuthorityRegistry, context.Context) {
		store, registry, ctx := provisionFixture(t, peerOrigin)
		statements := []string{
			"DELETE FROM log_service_peer_local_control",
			"INSERT INTO athletes VALUES('" + provisionAthlete + "','Athlete')",
			"INSERT INTO events VALUES('" + provisionEvent + "','Event')",
			"INSERT INTO contingent VALUES('" + provisionContingent + "','" + provisionEvent + "','Team')",
			"INSERT INTO match_schedule VALUES('" + provisionMatch + "','" + provisionEvent + "',2,'pending','{}',0)",
			"INSERT INTO match_schedule VALUES('01M80TQZZWD6H6T8Q3KF7XHY3G','" + provisionEvent + "',NULL,'pending','{}',0)",
			"INSERT INTO scores VALUES('" + provisionScore + "','" + provisionMatch + "',3)",
		}
		for _, statement := range statements {
			if _, err := store.pool.Exec(ctx, statement); err != nil {
				t.Fatal(err)
			}
		}
		return store, registry, ctx
	}
	store, registry, ctx := seed()
	mode, err := registry.PeerMode(ctx)
	if err != nil || mode.Enabled || mode.UnboundTotal != 6 {
		t.Fatalf("initial peer mode: %+v %v", mode, err)
	}
	var known *app.Error
	if err := registry.EnablePeerMode(ctx, peerOrigin, actorID); !errors.As(err, &known) || known.Code != "AUTHORITY_REQUIRED" {
		t.Fatalf("enabled without catalog owner: %v", err)
	}
	if _, err := registry.AdoptScope(ctx, provisionEvent, peerOrigin); !errors.As(err, &known) || known.Code != "AUTHORITY_REQUIRED" {
		t.Fatalf("adopted event without planning owner: %v", err)
	}
	assignCatalog(t, ctx, registry, peerOrigin)
	if err := registry.EnablePeerMode(ctx, peerOrigin, actorID); !errors.As(err, &known) || known.Code != "RECORDS_NOT_ADOPTED" {
		t.Fatalf("enabled with unbound records: %v", err)
	}
	event := domain.Authority{ScopeID: provisionEvent, Scope: domain.Planning, OwnerNodeID: peerOrigin, Epoch: 1, Origin: domain.ConfiguredAuthority}
	if err := registry.AssignPlanningAuthority(ctx, event, actorID); err != nil {
		t.Fatal(err)
	}
	for scope, expected := range map[string]int64{domain.CatalogScopeID: 1, provisionEvent: 5} {
		if bound, err := registry.AdoptScope(ctx, scope, peerOrigin); err != nil || bound != expected {
			t.Fatalf("adopt %s: bound=%d err=%v", scope, bound, err)
		}
	}
	var unassigned int
	if err := store.pool.QueryRow(ctx, "SELECT count(*) FROM log_service_peer_ownership WHERE entity_id='01M80TQZZWD6H6T8Q3KF7XHY3G' AND arena=0").Scan(&unassigned); err != nil || unassigned != 2 {
		t.Fatal("unassigned-arena schedule did not receive planning and undelegated execution ownership")
	}
	if err := registry.EnablePeerMode(ctx, peerOrigin, actorID); err != nil {
		t.Fatal(err)
	}
	if err := registry.EnablePeerMode(ctx, peerOrigin, actorID); !errors.As(err, &known) || known.Code != "PEER_MODE_ENABLED" {
		t.Fatalf("repeat enable: %v", err)
	}
	if err := provisionWrite(ctx, store, "planning", "contingent", provisionContingent, "UPDATE contingent SET name='Renamed' WHERE id='"+provisionContingent+"'"); err != nil {
		t.Fatalf("owner could not edit an adopted record: %v", err)
	}
	// A second installation adopting the same data derives identical ownership fences.
	other, otherRegistry, _ := seed()
	assignCatalog(t, ctx, otherRegistry, peerOrigin)
	if err := otherRegistry.AssignPlanningAuthority(ctx, event, actorID); err != nil {
		t.Fatal(err)
	}
	for _, scope := range []string{domain.CatalogScopeID, provisionEvent} {
		if _, err := otherRegistry.AdoptScope(ctx, scope, peerOrigin); err != nil {
			t.Fatal(err)
		}
	}
	read := func(s *Store) string {
		var out string
		if err := s.pool.QueryRow(ctx, "SELECT string_agg(concat_ws('|',event_id,entity_kind,entity_id,ownership_scope,arena,owner_node_id,authority_epoch),',' ORDER BY entity_kind,entity_id,ownership_scope) FROM log_service_peer_ownership WHERE entity_kind<>'contingent'").Scan(&out); err != nil {
			t.Fatal(err)
		}
		return out
	}
	if read(store) != read(other) {
		t.Fatal("independent adoption derived different ownership")
	}
}

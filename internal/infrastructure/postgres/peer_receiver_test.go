package postgres

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	app "github.com/jawimanagement/log-services/internal/application/peersync"
	domain "github.com/jawimanagement/log-services/internal/domain/peersync"
	"github.com/jawimanagement/log-services/internal/presentation/peerhttp"
)

const inboundID = "01M80TQZZWD6H6T8Q3KF7XHY35"
const destinationID = "01M80TQZZWD6H6T8Q3KF7XHY34"

// incomingFixture provisions only temporary test identities, a narrowly scoped incoming grant and one route.
func incomingFixture(t *testing.T) (*Store, context.Context, app.Principal) {
	t.Helper()
	store, ctx := testStore(t)
	if _, err := store.Prepare(ctx, func() {}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.pool.Exec(ctx, "UPDATE log_service_control SET enabled=true"); err != nil {
		t.Fatal(err)
	}
	for id, name := range map[string]string{peerOrigin: "local", peerEvent: "sender", destinationID: "destination"} {
		if _, err := store.pool.Exec(ctx, `INSERT INTO log_service_peer_nodes(id,name,capabilities,is_local) VALUES($1,$2,ARRAY['centralized'],$3)`, id, name, id == peerOrigin); err != nil {
			t.Fatal(err)
		}
		if _, err := store.pool.Exec(ctx, `INSERT INTO log_service_peers(node_id,endpoint,enabled) VALUES($1,'http://localhost:3012',true)`, id); err != nil {
			t.Fatal(err)
		}
		if _, err := store.pool.Exec(ctx, `INSERT INTO log_service_peer_credentials(id,peer_node_id,secret_ciphertext) VALUES($1,$1,decode('01','hex'))`, id); err != nil {
			t.Fatal(err)
		}
		if _, err := store.pool.Exec(ctx, `INSERT INTO log_service_peer_routes(id,peer_node_id,revision_number,scopes,credential_revision_id,enabled) VALUES($1,$1,1,$2,$1,true)`, id, `[{"event_id":"`+peerEvent+`","all_arenas":true}]`); err != nil {
			t.Fatal(err)
		}
	}
	hash := sha256.Sum256(bytes.Repeat([]byte{7}, 32))
	if _, err := store.pool.Exec(ctx, `INSERT INTO log_service_peer_inbound_credentials(id,peer_node_id,token_hash) VALUES($1,$2,$3)`, inboundID, peerEvent, hash[:]); err != nil {
		t.Fatal(err)
	}
	if _, err := store.pool.Exec(ctx, `INSERT INTO log_service_peer_inbound_grants(id,peer_node_id,revision_number,scopes,origin_node_ids,enabled) VALUES('grant',$1,1,$2,$3,true)`, peerEvent, `[{"event_id":"`+peerEvent+`","arenas":[1]}]`, []string{peerEvent}); err != nil {
		t.Fatal(err)
	}
	if err := store.PeerReceiverReady(ctx); err != nil {
		t.Fatal(err)
	}
	actor, err := store.Authenticate(ctx, inboundID, bytes.Repeat([]byte{7}, 32))
	if err != nil {
		t.Fatal(err)
	}
	return store, ctx, actor
}

// incomingGroup builds a fixture whose origin is the authenticated sender, not the receiving local installation.
func incomingGroup(t *testing.T) domain.Group {
	t.Helper()
	g := domain.Group{ProtocolVersion: 1, PayloadVersion: 1, ID: peerGroup, OriginNodeID: peerEvent, EventID: peerEvent, OriginTransactionID: "pg:receiver", Sequence: 1,
		Changes: []domain.Change{{ID: peerGroup, Entity: domain.Entity{Kind: "match_schedule", ID: peerGroup}, Arena: 1, Scope: domain.Execution, Operation: domain.Patch,
			Version: domain.Version{OwnerNodeID: peerEvent, Epoch: 1, Expected: 0, Result: 1}, Fields: map[string]json.RawMessage{"status": json.RawMessage(`"running"`)}}}}
	sealIncoming(t, &g)
	return g
}

// sealIncoming recomputes fixture integrity after a deliberately changed payload or identity.
func sealIncoming(t *testing.T, g *domain.Group) {
	t.Helper()
	var err error
	g.Digest, err = g.ContentDigest()
	if err != nil {
		t.Fatal(err)
	}
}

// assertReceiverCode compares only safe failure categories and hides adapter internals from assertions.
func assertReceiverCode(t *testing.T, err error, code string) {
	t.Helper()
	var failure *app.Failure
	if !errors.As(err, &failure) || failure.Code != code {
		t.Fatalf("expected %s, got %v", code, err)
	}
}

// TestIncomingAcceptanceReplayAndBlockedForwarding simulates lost acknowledgment and excludes sender/origin/local loops.
func TestIncomingAcceptanceReplayAndBlockedForwarding(t *testing.T) {
	store, ctx, actor := incomingFixture(t)
	g := incomingGroup(t)
	ack, err := store.Accept(ctx, actor, g)
	if err != nil {
		t.Fatal(err)
	}
	if err := ack.ValidateFor(g); err != nil || ack.State != domain.Received {
		t.Fatal("receipt did not describe durable acceptance")
	}
	// New application instance after the first commit: no in-memory acknowledgment is retained.
	restarted := app.Receiver{Store: store}
	retry, err := restarted.Receive(ctx, actor, g)
	if err != nil || retry != ack {
		t.Fatal("lost acknowledgment replay changed state")
	}
	var count int
	if err := store.pool.QueryRow(ctx, "SELECT count(*) FROM log_service_peer_groups").Scan(&count); err != nil || count != 1 {
		t.Fatal("duplicate inbox effects")
	}
	var credentialRevision, grantRevision string
	if err := store.pool.QueryRow(ctx, "SELECT accepted_credential_revision_id,accepted_grant_revision_id FROM log_service_peer_groups").Scan(&credentialRevision, &grantRevision); err != nil || credentialRevision != inboundID || grantRevision != "grant" {
		t.Fatal("acceptance lost authorization provenance")
	}
	var peer, state string
	if err := store.pool.QueryRow(ctx, "SELECT peer_node_id,state FROM log_service_peer_forwarding").Scan(&peer, &state); err != nil || peer != destinationID || state != string(domain.ForwardBlocked) {
		t.Fatal("forwarding was not frozen/blocked correctly")
	}
	if _, err := store.pool.Exec(ctx, "UPDATE log_service_peer_routes SET enabled=false"); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Accept(ctx, actor, g); err != nil {
		t.Fatal(err)
	}
	if err := store.pool.QueryRow(ctx, "SELECT count(*) FROM log_service_peer_forwarding").Scan(&count); err != nil || count != 1 {
		t.Fatal("duplicate acceptance resampled route membership")
	}
}

// TestIncomingRevocationRotationAndScope rejects cached principals, mixed scopes and undelegated origins.
func TestIncomingRevocationRotationAndScope(t *testing.T) {
	store, ctx, actor := incomingFixture(t)
	g := incomingGroup(t)
	other := g.Changes[0]
	other.ID = destinationID
	other.Entity.ID = destinationID
	other.Arena = 2
	g.Changes = append(g.Changes, other)
	sealIncoming(t, &g)
	_, err := store.Accept(ctx, actor, g)
	assertReceiverCode(t, err, "FORBIDDEN")
	var count int
	if err := store.pool.QueryRow(ctx, "SELECT count(*) FROM log_service_peer_groups").Scan(&count); err != nil || count != 0 {
		t.Fatal("partial group was persisted")
	}
	g = incomingGroup(t)
	g.OriginNodeID = destinationID
	g.Changes[0].Version.OwnerNodeID = destinationID
	sealIncoming(t, &g)
	_, err = store.Accept(ctx, actor, g)
	assertReceiverCode(t, err, "FORBIDDEN")
	newHash := sha256.Sum256(bytes.Repeat([]byte{8}, 32))
	if _, err := store.pool.Exec(ctx, `INSERT INTO log_service_peer_inbound_credentials(id,peer_node_id,token_hash) VALUES($1,$2,$3)`, destinationID, peerEvent, newHash[:]); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Authenticate(ctx, destinationID, bytes.Repeat([]byte{8}, 32)); err != nil {
		t.Fatal("new credential was not usable during rotation")
	}
	if _, err := store.pool.Exec(ctx, "UPDATE log_service_peer_inbound_credentials SET revoked_at=now() WHERE id=$1", inboundID); err != nil {
		t.Fatal(err)
	}
	_, err = store.Accept(ctx, actor, incomingGroup(t))
	assertReceiverCode(t, err, "FORBIDDEN")
	_, err = store.Authenticate(ctx, inboundID, bytes.Repeat([]byte{7}, 32))
	assertReceiverCode(t, err, "UNAUTHENTICATED")
	newActor, err := store.Authenticate(ctx, destinationID, bytes.Repeat([]byte{8}, 32))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Accept(ctx, newActor, incomingGroup(t)); err != nil {
		t.Fatal(err)
	}
	if _, err := store.pool.Exec(ctx, "UPDATE log_service_peer_inbound_grants SET enabled=false,revoked_at=now()"); err != nil {
		t.Fatal(err)
	}
	_, err = store.Accept(ctx, newActor, incomingGroup(t))
	assertReceiverCode(t, err, "FORBIDDEN")
}

// TestIncomingIdentityConflictsAndAtomicRollback verifies no ACK/inbox survives a failed routing transaction.
func TestIncomingIdentityConflictsAndAtomicRollback(t *testing.T) {
	store, ctx, actor := incomingFixture(t)
	g := incomingGroup(t)
	if _, err := store.pool.Exec(ctx, "UPDATE log_service_peer_routes SET scopes='[{}]' WHERE peer_node_id=$1", destinationID); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Accept(ctx, actor, g); err == nil {
		t.Fatal("invalid route configuration acknowledged an inbox")
	}
	var count int
	if err := store.pool.QueryRow(ctx, "SELECT count(*) FROM log_service_peer_groups").Scan(&count); err != nil || count != 0 {
		t.Fatal("partial inbox committed")
	}
	if _, err := store.pool.Exec(ctx, "UPDATE log_service_peer_routes SET scopes=$1 WHERE peer_node_id=$2", `[{"event_id":"`+peerEvent+`","all_arenas":true}]`, destinationID); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Accept(ctx, actor, g); err != nil {
		t.Fatal(err)
	}
	g.Changes[0].Fields["status"] = json.RawMessage(`"finished"`)
	sealIncoming(t, &g)
	_, err := store.Accept(ctx, actor, g)
	assertReceiverCode(t, err, "IDENTITY_CONFLICT")
	g = incomingGroup(t)
	g.ID = destinationID
	sealIncoming(t, &g)
	_, err = store.Accept(ctx, actor, g)
	assertReceiverCode(t, err, "IDENTITY_CONFLICT")
}

// TestIncomingConcurrentDuplicates uses independent pools so both requests race on the same durable identity.
func TestIncomingConcurrentDuplicates(t *testing.T) {
	store, ctx, actor := incomingFixture(t)
	pool, err := pgxpool.NewWithConfig(ctx, store.pool.Config().Copy())
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	second := &Store{pool: pool, schema: store.schema, migrations: store.migrations}
	results := make(chan error, 2)
	g := incomingGroup(t)
	for _, target := range []*Store{store, second} {
		go func(s *Store) { _, err := s.Accept(ctx, actor, g); results <- err }(target)
	}
	for range 2 {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	var count int
	if err := store.pool.QueryRow(ctx, "SELECT count(*) FROM log_service_peer_forwarding").Scan(&count); err != nil || count != 1 {
		t.Fatal("concurrent duplicate forwarding")
	}
}

// TestIncomingPausedAndExpiredCredentials keeps global operator pause effective at the acceptance transaction.
func TestIncomingPausedAndExpiredCredentials(t *testing.T) {
	store, ctx, actor := incomingFixture(t)
	if _, err := store.pool.Exec(ctx, "UPDATE log_service_control SET enabled=false"); err != nil {
		t.Fatal(err)
	}
	_, err := store.Accept(ctx, actor, incomingGroup(t))
	assertReceiverCode(t, err, "RECEIVER_PAUSED")
	if _, err := store.pool.Exec(ctx, "UPDATE log_service_control SET enabled=true"); err != nil {
		t.Fatal(err)
	}
	if _, err := store.pool.Exec(ctx, "UPDATE log_service_peer_inbound_credentials SET created_at=now()-interval '2 hours',expires_at=now()-interval '1 hour' WHERE id=$1", inboundID); err != nil {
		t.Fatal(err)
	}
	_, err = store.Authenticate(ctx, inboundID, bytes.Repeat([]byte{7}, 32))
	assertReceiverCode(t, err, "UNAUTHENTICATED")
	_, err = store.Accept(ctx, actor, incomingGroup(t))
	assertReceiverCode(t, err, "FORBIDDEN")
}

// TestIncomingCannotInventLocalOrigin prevents a trusted relay grant from creating new events as this installation.
func TestIncomingCannotInventLocalOrigin(t *testing.T) {
	store, ctx, actor := incomingFixture(t)
	if _, err := store.pool.Exec(ctx, "UPDATE log_service_peer_inbound_grants SET origin_node_ids=array_append(origin_node_ids,$1)", peerOrigin); err != nil {
		t.Fatal(err)
	}
	g := incomingGroup(t)
	g.OriginNodeID = peerOrigin
	g.Changes[0].Version.OwnerNodeID = peerOrigin
	sealIncoming(t, &g)
	_, err := store.Accept(ctx, actor, g)
	assertReceiverCode(t, err, "FORBIDDEN")
}

// TestIncomingHTTPRoundTrip exercises the actual strict handler and PostgreSQL authentication/acceptance together.
func TestIncomingHTTPRoundTrip(t *testing.T) {
	store, ctx, _ := incomingFixture(t)
	g := incomingGroup(t)
	body, err := json.Marshal(g)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(peerhttp.Handler(store, app.Receiver{Store: store}))
	defer server.Close()
	for range 2 {
		request, err := http.NewRequestWithContext(ctx, "POST", server.URL+"/v1/sync/groups", bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		request.Header.Set("Content-Type", "application/json")
		request.Header.Set("Authorization", "Bearer "+inboundID+"."+base64.RawURLEncoding.EncodeToString(bytes.Repeat([]byte{7}, 32)))
		response, err := server.Client().Do(request)
		if err != nil {
			t.Fatal(err)
		}
		data, err := io.ReadAll(response.Body)
		_ = response.Body.Close()
		if err != nil {
			t.Fatal(err)
		}
		if response.StatusCode != 202 {
			t.Fatalf("peer HTTP status: %d", response.StatusCode)
		}
		var ack domain.Acknowledgment
		if err := json.Unmarshal(data, &ack); err != nil {
			t.Fatal(err)
		}
		if err := ack.ValidateFor(g); err != nil || ack.State != domain.Received {
			t.Fatal("HTTP acknowledgment does not match durable group")
		}
	}
	var count int
	if err := store.pool.QueryRow(ctx, "SELECT count(*) FROM log_service_peer_groups").Scan(&count); err != nil || count != 1 {
		t.Fatal("HTTP retransmission duplicated inbox")
	}
}

// TestIncomingReceiptStatusAuthorizationAndPause permits read-only progress while paused and enforces live revocation.
func TestIncomingReceiptStatusAuthorizationAndPause(t *testing.T) {
	store, ctx, actor := incomingFixture(t)
	g := incomingGroup(t)
	if _, err := store.Accept(ctx, actor, g); err != nil {
		t.Fatal(err)
	}
	if _, err := store.pool.Exec(ctx, "UPDATE log_service_control SET enabled=false"); err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(peerhttp.Handler(store, app.Receiver{Store: store}))
	defer server.Close()
	for _, revoked := range []bool{false, true} {
		if revoked {
			if _, err := store.pool.Exec(ctx, "UPDATE log_service_peer_inbound_grants SET enabled=false,revoked_at=now()"); err != nil {
				t.Fatal(err)
			}
		}
		request, _ := http.NewRequestWithContext(ctx, "GET", server.URL+"/v1/sync/groups/"+g.OriginNodeID+"/"+g.ID, nil)
		request.Header.Set("Authorization", "Bearer "+inboundID+"."+base64.RawURLEncoding.EncodeToString(bytes.Repeat([]byte{7}, 32)))
		response, err := server.Client().Do(request)
		if err != nil {
			t.Fatal(err)
		}
		data, err := io.ReadAll(response.Body)
		_ = response.Body.Close()
		if err != nil {
			t.Fatal(err)
		}
		if revoked {
			if response.StatusCode != 403 {
				t.Fatal("revoked scope could inspect a receipt")
			}
			continue
		}
		var ack domain.Acknowledgment
		if response.StatusCode != 200 || json.Unmarshal(data, &ack) != nil || ack.ValidateFor(g) != nil || ack.State != domain.Received {
			t.Fatal("paused receipt check did not return authorized durable state")
		}
		if bytes.Contains(data, []byte("changes")) || bytes.Contains(data, []byte("running")) {
			t.Fatal("receipt status leaked business contents")
		}
	}
}

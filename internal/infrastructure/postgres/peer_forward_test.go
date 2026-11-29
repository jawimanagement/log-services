package postgres

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jawimanagement/log-services/internal/application/integrations"
	app "github.com/jawimanagement/log-services/internal/application/peersync"
	domain "github.com/jawimanagement/log-services/internal/domain/peersync"
	"github.com/jawimanagement/log-services/internal/infrastructure/peerclient"
	"github.com/jawimanagement/log-services/internal/infrastructure/secrets"
	"github.com/jawimanagement/log-services/internal/presentation/peerhttp"
)

// forwardTransport injects classified responses without exposing encrypted storage to transport assertions.
type forwardTransport struct {
	failure error
	state   domain.ApplicationState
	calls   int
}

// Exchange simulates one bounded transport request after current route authorization has been checked.
func (f *forwardTransport) Exchange(_ context.Context, _ app.Connection, group domain.Group, _ bool) (domain.Acknowledgment, error) {
	f.calls++
	if f.failure != nil {
		return domain.Acknowledgment{}, f.failure
	}
	state := f.state
	if state == "" {
		state = domain.Received
	}
	return domain.Acknowledgment{OriginNodeID: group.OriginNodeID, GroupID: group.ID, Digest: group.Digest, State: state}, nil
}

// peerVault uses only deterministic fixture keys; real environment secrets are never copied into tests.
func peerVault(t *testing.T) *secrets.Vault {
	t.Helper()
	vault, err := secrets.New(base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{9}, 32)))
	if err != nil {
		t.Fatal(err)
	}
	return vault
}

// forwardFixture creates an accepted/applied remote group with one runnable outbound obligation.
func forwardFixture(t *testing.T) (*Store, context.Context, domain.Group, PeerSender, *forwardTransport) {
	t.Helper()
	store, ctx, actor := incomingFixture(t)
	vault := peerVault(t)
	ciphertext, _ := vault.EncryptPeerCredential(inboundID+"."+base64.RawURLEncoding.EncodeToString(bytes.Repeat([]byte{7}, 32)), destinationID)
	if _, err := store.pool.Exec(ctx, "UPDATE log_service_peer_credentials SET secret_ciphertext=$1 WHERE id=$2", ciphertext, destinationID); err != nil {
		t.Fatal(err)
	}
	g := incomingGroup(t)
	if _, err := store.Accept(ctx, actor, g); err != nil {
		t.Fatal(err)
	}
	if err := store.Complete(ctx, domain.ApplicationReceipt{OriginNodeID: g.OriginNodeID, GroupID: g.ID, Digest: g.Digest, AppliedAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	transport := &forwardTransport{}
	return store, ctx, g, PeerSender{Store: store, Secrets: vault, Transport: transport}, transport
}

// advanceForwardClock makes scheduled fixture work eligible without waiting or mutating production state.
func advanceForwardClock(t *testing.T, store *Store, ctx context.Context) {
	t.Helper()
	if _, err := store.pool.Exec(ctx, "UPDATE log_service_peer_forwarding SET next_attempt_at=clock_timestamp(),remote_check_at=CASE WHEN state='delivered' THEN clock_timestamp() ELSE remote_check_at END"); err != nil {
		t.Fatal(err)
	}
}

// TestPeerForwardAcceptanceAndApplicationProgress separates acceptance, last-observed application and source acknowledgment.
func TestPeerForwardAcceptanceAndApplicationProgress(t *testing.T) {
	store, ctx, g, sender, transport := forwardFixture(t)
	worker := app.Forwarder{Ledger: store, Delivery: sender, WorkerID: "fixture-worker"}
	if err := worker.Once(ctx); err != nil {
		t.Fatal(err)
	}
	var state, remote string
	var attempts int
	if err := store.pool.QueryRow(ctx, "SELECT state,remote_state,attempt_count FROM log_service_peer_forwarding").Scan(&state, &remote, &attempts); err != nil || state != "delivered" || remote != "received" || attempts != 1 {
		t.Fatal("durable receipt was confused with remote application")
	}
	transport.state = domain.Applied
	advanceForwardClock(t, store, ctx)
	if err := worker.Once(ctx); err != nil {
		t.Fatal(err)
	}
	view, err := store.Snapshot(ctx)
	if err != nil || len(view.PeerForwarding) != 1 || view.PeerForwarding[0].RemoteState == nil || *view.PeerForwarding[0].RemoteState != "applied" || view.PeerForwarding[0].Attempts != 1 {
		t.Fatalf("remote application observation was not exposed safely: %v", err)
	}
	raw, _ := json.Marshal(view)
	if bytes.Contains(raw, []byte("secret_ciphertext")) || bytes.Contains(raw, []byte("http://localhost")) || bytes.Contains(raw, []byte("canonical_content")) {
		t.Fatal("management view exposed peer secrets or source contents")
	}
	if err := worker.Once(ctx); err != nil || transport.calls != 2 {
		t.Fatal("terminal application state was polled forever")
	}
	// A duplicate matching receipt cannot repeat delivery side effects or resample routing.
	if _, err := store.Accept(ctx, app.Principal{NodeID: peerEvent, CredentialRevisionID: inboundID}, g); err != nil {
		t.Fatal(err)
	}
}

// TestPeerForwardWaitBudgetAndProtocolLimit keeps unavailable peers waiting, with only protocol failures spending attempts.
func TestPeerForwardWaitBudgetAndProtocolLimit(t *testing.T) {
	store, ctx, _, sender, transport := forwardFixture(t)
	worker := app.Forwarder{Ledger: store, Delivery: sender, WorkerID: "fixture-worker"}
	transport.failure = &app.DeliveryFailure{Code: "PEER_UNAVAILABLE", Waiting: true, RetryAfter: time.Minute}
	for range 5 {
		advanceForwardClock(t, store, ctx)
		if err := worker.Once(ctx); err != nil {
			t.Fatal(err)
		}
	}
	var attempts, waits int
	var state string
	var delay bool
	if err := store.pool.QueryRow(ctx, "SELECT attempt_count,connection_failures,state,next_attempt_at>clock_timestamp()+interval '50 seconds' FROM log_service_peer_forwarding").Scan(&attempts, &waits, &state, &delay); err != nil || attempts != 0 || waits != 5 || state != "retry_waiting" || !delay {
		t.Fatal("connectivity/backpressure spent processing attempts or ignored retry delay")
	}
	transport.failure = &app.DeliveryFailure{Code: "INVALID_ACKNOWLEDGMENT"}
	for range 3 {
		advanceForwardClock(t, store, ctx)
		if err := worker.Once(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.pool.QueryRow(ctx, "SELECT attempt_count,state FROM log_service_peer_forwarding").Scan(&attempts, &state); err != nil || attempts != 3 || state != "needs_attention" {
		t.Fatal("route's default three processing failures were not enforced")
	}
	advanceForwardClock(t, store, ctx)
	if err := worker.Once(ctx); err != nil || transport.calls != 8 {
		t.Fatal("exhausted work executed again")
	}
}

// TestPeerForwardStatusFailurePreservesAcceptance never downgrades delivery after an unavailable or revoked status request.
func TestPeerForwardStatusFailurePreservesAcceptance(t *testing.T) {
	store, ctx, _, sender, transport := forwardFixture(t)
	worker := app.Forwarder{Ledger: store, Delivery: sender, WorkerID: "fixture-worker"}
	if err := worker.Once(ctx); err != nil {
		t.Fatal(err)
	}
	transport.failure = &app.DeliveryFailure{Code: "PEER_UNREACHABLE", Waiting: true}
	for range 4 {
		advanceForwardClock(t, store, ctx)
		if err := worker.Once(ctx); err != nil {
			t.Fatal(err)
		}
		var bounded bool
		if err := store.pool.QueryRow(ctx, "SELECT remote_check_at>=clock_timestamp()+interval '29 seconds' FROM log_service_peer_forwarding").Scan(&bounded); err != nil || !bounded {
			t.Fatal("failed status checks bypassed the minimum polling interval")
		}
	}
	transport.failure = &app.DeliveryFailure{Code: "PEER_AUTHORIZATION_REJECTED", Attention: true}
	advanceForwardClock(t, store, ctx)
	if err := worker.Once(ctx); err != nil {
		t.Fatal(err)
	}
	var accepted, stopped bool
	var attempts int
	if err := store.pool.QueryRow(ctx, "SELECT state='delivered' AND delivered_at IS NOT NULL,remote_check_at IS NULL,attempt_count FROM log_service_peer_forwarding").Scan(&accepted, &stopped, &attempts); err != nil || !accepted || !stopped || attempts != 1 {
		t.Fatal("status failure erased acceptance or spent delivery attempts")
	}
}

// TestPeerForwardIndependentDestinations allows a healthy recipient to progress while the same group's other recipient waits.
func TestPeerForwardIndependentDestinations(t *testing.T) {
	store, ctx, actor := incomingFixture(t)
	for _, statement := range []string{
		"INSERT INTO log_service_peer_nodes(id,name,capabilities) VALUES('" + actorID + "','independent',ARRAY['arena'])",
		"INSERT INTO log_service_peers(node_id,endpoint,enabled) VALUES('" + actorID + "','http://localhost:3999',true)",
		"INSERT INTO log_service_peer_credentials(id,peer_node_id,secret_ciphertext) VALUES('" + actorID + "','" + actorID + "',decode('01','hex'))",
		"INSERT INTO log_service_peer_routes(id,peer_node_id,revision_number,scopes,credential_revision_id,enabled) VALUES('" + actorID + "','" + actorID + "',1,'[{\"event_id\":\"" + peerEvent + "\",\"all_arenas\":true}]','" + actorID + "',true)",
	} {
		if _, err := store.pool.Exec(ctx, statement); err != nil {
			t.Fatal(err)
		}
	}
	g := incomingGroup(t)
	if _, err := store.Accept(ctx, actor, g); err != nil {
		t.Fatal(err)
	}
	if err := store.Complete(ctx, domain.ApplicationReceipt{OriginNodeID: g.OriginNodeID, GroupID: g.ID, Digest: g.Digest, AppliedAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	first, err := store.ClaimForward(ctx, "fixture-worker")
	if err != nil || first == nil {
		t.Fatal(err)
	}
	if err := store.FailForward(ctx, *first, app.DeliveryFailure{Code: "PEER_UNREACHABLE", Waiting: true}); err != nil {
		t.Fatal(err)
	}
	second, err := store.ClaimForward(ctx, "fixture-worker")
	if err != nil || second == nil || second.Route.PeerNodeID == first.Route.PeerNodeID || second.Group.ID != first.Group.ID {
		t.Fatal("offline destination blocked an independent recipient")
	}
}

// TestPeerForwardPauseRevocationAndRetargetFencing verifies no sends after completed control changes.
func TestPeerForwardPauseRevocationAndRetargetFencing(t *testing.T) {
	for _, change := range []string{
		"UPDATE log_service_control SET enabled=false",
		"UPDATE log_service_peer_routes SET enabled=false WHERE id='" + destinationID + "'",
		"UPDATE log_service_peer_credentials SET revoked_at=now() WHERE id='" + destinationID + "'",
		"UPDATE log_service_peers SET endpoint='http://127.0.0.1:3999' WHERE node_id='" + destinationID + "'",
		"UPDATE log_service_peer_routes SET scopes='[{\"event_id\":\"" + peerEvent + "\",\"arenas\":[1]}]' WHERE id='" + destinationID + "'",
	} {
		t.Run(change, func(t *testing.T) {
			store, ctx, _, sender, transport := forwardFixture(t)
			claim, err := store.ClaimForward(ctx, "fixture-worker")
			if err != nil || claim == nil {
				t.Fatal(err)
			}
			if _, err := store.pool.Exec(ctx, change); err != nil {
				t.Fatal(err)
			}
			_, err = sender.Send(ctx, claim.Route, claim.Group)
			var failure *app.DeliveryFailure
			if !errors.As(err, &failure) || transport.calls != 0 {
				t.Fatal("changed authorization or destination still transmitted")
			}
		})
	}
}

// TestPeerForwardOrderedStreamsAndIndependentDestinations blocks later known origin work without blocking other origins.
func TestPeerForwardOrderedStreamsAndIndependentDestinations(t *testing.T) {
	store, ctx, first, _, _ := forwardFixture(t)
	actor := app.Principal{NodeID: peerEvent, CredentialRevisionID: inboundID}
	second := first
	second.ID, second.Sequence, second.OriginTransactionID = integrations.NewID(), 2, "pg:later"
	sealIncoming(t, &second)
	if _, err := store.Accept(ctx, actor, second); err != nil {
		t.Fatal(err)
	}
	if err := store.Complete(ctx, domain.ApplicationReceipt{OriginNodeID: second.OriginNodeID, GroupID: second.ID, Digest: second.Digest, AppliedAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	claim, err := store.ClaimForward(ctx, "fixture-worker")
	if err != nil || claim == nil || claim.Group.ID != first.ID {
		t.Fatal("oldest known sequence was overtaken")
	}
	if err := store.FailForward(ctx, *claim, app.DeliveryFailure{Code: "PEER_UNREACHABLE", Waiting: true}); err != nil {
		t.Fatal(err)
	}
	if next, err := store.ClaimForward(ctx, "fixture-worker"); err != nil || next != nil {
		t.Fatal("later group overtook unresolved predecessor")
	}
	other := first
	other.OriginNodeID, other.ID, other.OriginTransactionID = actorID, integrations.NewID(), "pg:independent"
	other.Changes = append([]domain.Change(nil), first.Changes...)
	other.Changes[0].Version.OwnerNodeID = actorID
	sealIncoming(t, &other)
	if _, err := store.pool.Exec(ctx, "UPDATE log_service_peer_inbound_grants SET origin_node_ids=array_append(origin_node_ids,$1)", actorID); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Accept(ctx, actor, other); err != nil {
		t.Fatal(err)
	}
	if err := store.Complete(ctx, domain.ApplicationReceipt{OriginNodeID: other.OriginNodeID, GroupID: other.ID, Digest: other.Digest, AppliedAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	if next, err := store.ClaimForward(ctx, "fixture-worker"); err != nil || next == nil || next.Group.OriginNodeID != actorID {
		t.Fatal("independent stream was blocked by another origin")
	}
}

// TestPeerForwardInterruptedReplayAndStaleCompletion verifies lease recovery never invents a fresh group identity.
func TestPeerForwardInterruptedReplayAndStaleCompletion(t *testing.T) {
	store, ctx, _, sender, _ := forwardFixture(t)
	old, err := store.ClaimForward(ctx, "old-worker")
	if err != nil || old == nil {
		t.Fatal(err)
	}
	ack, err := sender.Send(ctx, old.Route, old.Group)
	if err != nil {
		t.Fatal(err)
	}
	// Crash after remote acceptance but before local completion.
	if _, err := store.pool.Exec(ctx, "UPDATE log_service_peer_forwarding SET lease_expires_at=clock_timestamp()-interval '1 second'"); err != nil {
		t.Fatal(err)
	}
	if _, err := store.ClaimForward(ctx, "new-worker"); err != nil {
		t.Fatal(err)
	}
	advanceForwardClock(t, store, ctx)
	retry, err := store.ClaimForward(ctx, "new-worker")
	if err != nil || retry == nil || retry.ID == old.ID || retry.Group.Digest != old.Group.Digest || retry.Group.ID != old.Group.ID {
		t.Fatal("interrupted retry changed identity or lost its lease")
	}
	if err := store.FailForward(ctx, *old, app.DeliveryFailure{Code: "STALE_FAILURE", Attention: true}); err != nil {
		t.Fatal(err)
	}
	if err := store.FinishForward(ctx, *old, ack); err != nil {
		t.Fatal(err)
	}
	var state, claim string
	if err := store.pool.QueryRow(ctx, "SELECT state,claim_id FROM log_service_peer_forwarding").Scan(&state, &claim); err != nil || state != "sending" || claim != retry.ID {
		t.Fatal("stale completion changed the current claim")
	}
	if err := store.FinishForward(ctx, *retry, ack); err != nil {
		t.Fatal(err)
	}
}

// TestPeerForwardRealReceiverLostResponseAndStatus exercises actual sender/auth/inbox transport with independent databases.
func TestPeerForwardRealReceiverLostResponseAndStatus(t *testing.T) {
	source, ctx, group, sender, _ := forwardFixture(t)
	destination, _, actor := incomingFixture(t)
	// The destination identity is different from this forwarded origin; grants explicitly trust the relay.
	if _, err := destination.pool.Exec(ctx, "UPDATE log_service_peer_nodes SET is_local=false; UPDATE log_service_peer_nodes SET is_local=true WHERE id='"+destinationID+"'; UPDATE log_service_peer_inbound_grants SET scopes='[{\"event_id\":\""+peerEvent+"\",\"all_arenas\":true}]'"); err != nil {
		t.Fatal(err)
	}
	if _, err := destination.pool.Exec(ctx, "WITH updated AS (UPDATE log_service_peer_inbound_credentials SET peer_node_id=$1) UPDATE log_service_peer_inbound_grants SET peer_node_id=$1", peerOrigin); err != nil {
		t.Fatal(err)
	}
	actor.NodeID = peerOrigin
	var available atomic.Bool
	receiver := peerhttp.Handler(destination, app.Receiver{Store: destination})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !available.Load() {
			w.Header().Set("Retry-After", "5")
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		receiver.ServeHTTP(w, r)
	}))
	defer server.Close()
	if _, err := source.pool.Exec(ctx, "UPDATE log_service_peers SET endpoint=$1 WHERE node_id=$2;", server.URL, destinationID); err != nil {
		t.Fatal(err)
	}
	// Rebuild only this fixture obligation's initial snapshot before any send; production never retargets it.
	if _, err := source.pool.Exec(ctx, "UPDATE log_service_peer_forwarding SET endpoint_snapshot=$1", server.URL); err != nil {
		t.Fatal(err)
	}
	client := peerclient.New(true)
	defer client.Close()
	sender.Transport = client
	worker := app.Forwarder{Ledger: source, Delivery: sender, WorkerID: "restarted-worker"}
	if err := worker.Once(ctx); err != nil {
		t.Fatal(err)
	}
	var waiting bool
	if err := source.pool.QueryRow(ctx, "SELECT state='retry_waiting' AND attempt_count=0 FROM log_service_peer_forwarding").Scan(&waiting); err != nil || !waiting {
		t.Fatal("unavailable receiver spent processing budget")
	}
	available.Store(true)
	advanceForwardClock(t, source, ctx)
	old, err := source.ClaimForward(ctx, "old-worker")
	if err != nil || old == nil {
		t.Fatal(err)
	}
	ack, err := sender.Send(ctx, old.Route, group)
	if err != nil || ack.State != domain.Received {
		t.Fatalf("real acceptance failed: %v", err)
	}
	// Drop the ACK locally, restart the claim, then retransmit the same exact identity.
	if _, err := source.pool.Exec(ctx, "UPDATE log_service_peer_forwarding SET lease_expires_at=clock_timestamp()-interval '1 second'"); err != nil {
		t.Fatal(err)
	}
	if _, err := source.ClaimForward(ctx, "restarted-worker"); err != nil {
		t.Fatal(err)
	}
	advanceForwardClock(t, source, ctx)
	if err := worker.Once(ctx); err != nil {
		t.Fatal(err)
	}
	var count int
	if err := destination.pool.QueryRow(ctx, "SELECT count(*) FROM log_service_peer_groups").Scan(&count); err != nil || count != 1 {
		t.Fatal("lost-response replay duplicated the remote inbox")
	}
	if err := destination.Complete(ctx, domain.ApplicationReceipt{OriginNodeID: group.OriginNodeID, GroupID: group.ID, Digest: group.Digest, AppliedAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	advanceForwardClock(t, source, ctx)
	if err := worker.Once(ctx); err != nil {
		t.Fatal(err)
	}
	var remote string
	if err := source.pool.QueryRow(ctx, "SELECT remote_state FROM log_service_peer_forwarding").Scan(&remote); err != nil || remote != "applied" {
		t.Fatal("read-only application progress did not reach sender")
	}
	if _, err := destination.pool.Exec(ctx, "UPDATE log_service_peer_inbound_grants SET enabled=false,revoked_at=now()"); err != nil {
		t.Fatal(err)
	}
	if _, err := destination.ReadAcknowledgment(ctx, actor, group.OriginNodeID, group.ID); err == nil {
		t.Fatal("revoked delegation could still inspect a receipt")
	}
}

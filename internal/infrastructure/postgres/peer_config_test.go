package postgres

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	app "github.com/jawimanagement/log-services/internal/application/peerconfig"
	peerapp "github.com/jawimanagement/log-services/internal/application/peersync"
	domain "github.com/jawimanagement/log-services/internal/domain/peersync"
	"github.com/jawimanagement/log-services/internal/infrastructure/peerclient"
	"github.com/jawimanagement/log-services/internal/presentation/httpapi"
	"net/http/httptest"
	"testing"
	"time"
)

// configService uses the actual protected vault/HTTP adapter against isolated node fixtures.
func configService(t *testing.T, node lanNode) *app.Service {
	t.Helper()
	client := peerclient.New(true)
	t.Cleanup(client.Close)
	return &app.Service{Store: node.ledger, Vault: peerVault(t), Probe: client, SourceID: node.id, Flags: app.RuntimeFlags{AllowHTTP: true}}
}

// peerDraft produces a disabled complete-event configuration without credentials until the reciprocal exchange.
func peerDraft(node lanNode) app.PeerSettings {
	return app.PeerSettings{ID: node.id, Name: "Test recipient", Capabilities: []domain.Capability{domain.Arena, domain.Centralized}, Endpoint: node.server.URL, EventIDs: []string{peerEvent}, OriginNodeIDs: []string{peerEvent, peerOrigin, destinationID}}
}

// TestPeerConfigurationReciprocalIdentityAndSecretIsolation verifies paused-node pairing without business activation.
func TestPeerConfigurationReciprocalIdentityAndSecretIsolation(t *testing.T) {
	a, b := newLANNode(t, peerOrigin), newLANNode(t, peerEvent)
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	serviceA, serviceB := configService(t, a), configService(t, b)
	for _, pair := range []struct {
		service *app.Service
		peer    lanNode
	}{{serviceA, b}, {serviceB, a}} {
		if err := pair.service.PausePeer(ctx, pair.peer.id, actorID); err != nil {
			t.Fatal(err)
		}
		if _, err := pair.service.SavePeer(ctx, peerDraft(pair.peer), actorID); err != nil {
			t.Fatal(err)
		}
	}
	incoming, err := serviceB.IssueCredential(ctx, a.id, actorID)
	if err != nil {
		t.Fatal(err)
	}
	before, err := serviceA.Read(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var current app.PeerView
	for _, peer := range before.Peers {
		if peer.ID == b.id {
			current = peer
		}
	}
	input := peerDraft(b)
	input.BaseRevisionID = current.RevisionID
	input.Token = incoming.Token
	saved, err := serviceA.SavePeer(ctx, input, actorID)
	if err != nil {
		t.Fatal(err)
	}
	if saved.Enabled || !saved.HasOutboundToken || saved.TestCode != nil {
		t.Fatal("draft activated or inherited an older verification")
	}
	result, err := serviceA.TestPeer(ctx, b.id, saved.RevisionID, actorID)
	if err != nil || !result.Passed {
		t.Fatalf("paused identity handshake failed: %+v %v", result, err)
	}
	config, err := serviceA.Read(ctx)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(config)
	if bytes.Contains(raw, []byte(incoming.Token)) || bytes.Contains(raw, []byte("ciphertext")) || config.ActivationReady {
		t.Fatal("configuration exposed secret material or bypassed activation")
	}
	var hash []byte
	if err := b.ledger.pool.QueryRow(ctx, "SELECT token_hash FROM log_service_peer_inbound_credentials WHERE id=$1", incoming.ID).Scan(&hash); err != nil || len(hash) != 32 {
		t.Fatal("incoming credential was not stored as a digest")
	}
	// The same token cannot authenticate the peer on group/feed routes while its connection is paused.
	secret, _ := base64.RawURLEncoding.DecodeString(incoming.Token[27:])
	if _, err := b.ledger.Authenticate(ctx, incoming.ID, secret); err == nil {
		t.Fatal("setup probe credential bypassed the disabled business connection")
	}
	clear(secret)
	replacement, err := serviceB.IssueCredential(ctx, a.id, actorID)
	if err != nil || replacement.Token == incoming.Token {
		t.Fatal("credential rotation did not create fresh material", err)
	}
	result, err = serviceA.TestPeer(ctx, b.id, saved.RevisionID, actorID)
	if err != nil || result.Passed {
		t.Fatal("revoked setup credential remained valid", err)
	}
	// Reusing a saved outbound credential makes a fresh draft but never returns its plaintext.
	input.Token = ""
	input.UseStoredToken = true
	input.BaseRevisionID = saved.RevisionID
	next, err := serviceA.SavePeer(ctx, input, actorID)
	if err != nil || next.RevisionID == saved.RevisionID || next.TestCode != nil {
		t.Fatal("new revision reused verification", err)
	}
	if _, err := serviceA.SavePeer(ctx, input, actorID); err == nil {
		t.Fatal("stale configuration overwrote a replacement")
	}
	var audits int
	if err := a.ledger.pool.QueryRow(ctx, "SELECT count(*) FROM log_service_peer_config_audit").Scan(&audits); err != nil || audits < 5 {
		t.Fatal("configuration audit history missing", err)
	}
}

// TestPeerNodeIdentityAndTransportValidation keeps source identity stable and invalid configurations inert.
func TestPeerNodeIdentityAndTransportValidation(t *testing.T) {
	node := newLANNode(t, peerOrigin)
	ctx := t.Context()
	service := configService(t, node)
	local, err := service.SaveLocal(ctx, app.LocalSettings{Name: "Main scoring desk", Capabilities: []domain.Capability{domain.Arena, domain.Centralized}}, actorID)
	if err != nil || local.ID != node.id {
		t.Fatal("local source identity changed", err)
	}
	if _, err := service.SaveLocal(ctx, app.LocalSettings{Name: "Stale name", Capabilities: local.Capabilities}, actorID); err == nil {
		t.Fatal("stale local metadata overwrote the current revision")
	}
	draft := peerDraft(lanNode{id: peerEvent, server: node.server})
	if err := service.PausePeer(ctx, peerEvent, actorID); err != nil {
		t.Fatal(err)
	}
	for _, endpoint := range []string{"http://localhost:0", "https://example.com/path", "https://user:password@example.com", "https://example.com?query=value"} {
		draft.Endpoint = endpoint
		if _, err := service.SavePeer(ctx, draft, actorID); err == nil {
			t.Fatalf("invalid endpoint saved: %s", endpoint)
		}
	}
	service.Flags.AllowHTTP = false
	draft.Endpoint = "http://localhost:3011"
	if _, err := service.SavePeer(ctx, draft, actorID); err == nil {
		t.Fatal("HTTP was allowed without explicit opt-in")
	}
}

// TestPeerManagementStrictBodies rejects ambiguous or unauthenticated commands before any database effect.
func TestPeerManagementStrictBodies(t *testing.T) {
	node := newLANNode(t, peerOrigin)
	service := configService(t, node)
	handler := httpapi.Handler(nil, "private-management-token", nil, service)
	for _, body := range []string{`{"name":"x","name":"y","capabilities":["arena"],"base_revision_id":""}`, `{"NAME":"x","capabilities":["arena"],"base_revision_id":""}`, `{"name":"x","capabilities":["arena"],"base_revision_id":""} {}`, `{"confirmed":false}`} {
		request := httptest.NewRequest("PUT", "/v1/peers/node", bytes.NewBufferString(body))
		request.Header.Set("Authorization", "Bearer private-management-token")
		request.Header.Set("X-Actor-ID", actorID)
		request.Header.Set("Content-Type", "application/json")
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request)
		if response.Code != 400 {
			t.Fatalf("ambiguous body returned %d", response.Code)
		}
	}
	request := httptest.NewRequest("GET", "/v1/peers", nil)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != 401 {
		t.Fatal("private configuration bypassed authentication")
	}
	var count int
	if err := node.ledger.pool.QueryRow(t.Context(), "SELECT count(*) FROM log_service_peer_node_config").Scan(&count); err != nil || count != 0 {
		t.Fatal("rejected management body changed metadata", err)
	}
}

// TestPeerManagementRetryPreservesFrozenObligation verifies explicit retry cycles without altering destination or group identity.
func TestPeerManagementRetryPreservesFrozenObligation(t *testing.T) {
	a, b := newLANNode(t, peerEvent), newLANNode(t, peerOrigin)
	ctx := t.Context()
	linkLAN(t, a, b, ctx)
	original := localLANWrite(t, a, ctx, false)
	claim, err := a.ledger.ClaimForward(ctx, "failed-attempt")
	if err != nil || claim == nil {
		t.Fatal(err)
	}
	if err := a.ledger.FailForward(ctx, *claim, peerapp.DeliveryFailure{Code: "PEER_UNREACHABLE", Attention: true}); err != nil {
		t.Fatal(err)
	}
	service := configService(t, a)
	if err := service.RetryForward(ctx, claim.ForwardingID, actorID); err != nil {
		t.Fatal(err)
	}
	var state, origin, group, endpoint string
	var cycle, attempts, history int
	if err := a.ledger.pool.QueryRow(ctx, "SELECT state,origin_node_id,group_id,endpoint_snapshot,retry_cycle,attempt_count,(SELECT count(*) FROM log_service_peer_attempts WHERE forwarding_id=$1) FROM log_service_peer_forwarding WHERE id=$1", claim.ForwardingID).Scan(&state, &origin, &group, &endpoint, &cycle, &attempts, &history); err != nil {
		t.Fatal(err)
	}
	if state != "queued" || origin != original.OriginNodeID || group != original.ID || endpoint != b.server.URL || cycle != 2 || attempts != 0 || history != 1 {
		t.Fatal("retry discarded identity, destination or attempt history")
	}
	if err := service.RetryForward(ctx, claim.ForwardingID, actorID); err == nil {
		t.Fatal("repeated retry created another cycle for queued work")
	}
	if err := a.worker.Once(ctx); err != nil {
		t.Fatal(err)
	}
	if err := service.RetryForward(ctx, claim.ForwardingID, actorID); err == nil {
		t.Fatal("retry replayed a delivered group")
	}
	page, err := service.ForwardingHistory(ctx, claim.ForwardingID, 0)
	if err != nil || len(page.Items) != 2 || page.NextBefore != nil {
		t.Fatalf("delivery history: %+v %v", page, err)
	}
	if page.Items[0].RetryCycle != 2 || page.Items[0].Outcome != "accepted" || page.Items[1].RetryCycle != 1 || page.Items[1].ErrorCode == nil || *page.Items[1].ErrorCode != "PEER_UNREACHABLE" {
		t.Fatalf("history order or diagnostics changed: %+v", page.Items)
	}
	older, err := service.ForwardingHistory(ctx, claim.ForwardingID, page.Items[0].Ordinal)
	if err != nil || len(older.Items) != 1 || older.Items[0].RetryCycle != 1 {
		t.Fatalf("history cursor: %+v %v", older, err)
	}
	var known *app.Error
	if _, err := service.PullHistory(ctx, "01M80TQZZWD6H6T8Q3KF7XHY3Z", 0); !errors.As(err, &known) || known.Status != 404 {
		t.Fatalf("unknown pull history: %v", err)
	}
}

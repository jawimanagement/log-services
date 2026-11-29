package peerclient

import (
	"bytes"
	"context"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	app "github.com/jawimanagement/log-services/internal/application/peersync"
	domain "github.com/jawimanagement/log-services/internal/domain/peersync"
)

const fixtureNode = "01M80TQZZWD6H6T8Q3KF7XHY39"
const fixtureID = "01M80TQZZWD6H6T8Q3KF7XHY30"

// clientGroup preserves numeric JSON spelling and original origin identity through transport round trips.
func clientGroup(t *testing.T) domain.Group {
	t.Helper()
	g := domain.Group{ProtocolVersion: 1, PayloadVersion: 1, ID: fixtureID, OriginNodeID: fixtureNode,
		EventID: fixtureID, OriginTransactionID: "pg:original", Sequence: 1,
		Changes: []domain.Change{{ID: fixtureID, Entity: domain.Entity{Kind: "match_schedule", ID: fixtureID}, Arena: 1,
			Scope: domain.Execution, Operation: domain.Patch, Version: domain.Version{OwnerNodeID: fixtureNode, Epoch: 1, Expected: 0, Result: 1},
			Fields: map[string]json.RawMessage{"updated_at": json.RawMessage(`1.00`), "status": json.RawMessage(`"running"`)}}}}
	var err error
	g.Digest, err = g.ContentDigest()
	if err != nil {
		t.Fatal(err)
	}
	return g
}

// credential returns a canonical fixture token rather than reading any real environment secret.
func credential() string {
	return fixtureNode + "." + base64.RawURLEncoding.EncodeToString(bytes.Repeat([]byte{7}, 32))
}

// expectFailure checks only the safe failure contract, never raw remote diagnostics.
func expectFailure(t *testing.T, err error, code string, wait bool) {
	t.Helper()
	var failure *app.DeliveryFailure
	if !errors.As(err, &failure) || failure.Code != code || failure.Waiting != wait {
		t.Fatalf("expected %s waiting=%t; got %v", code, wait, err)
	}
}

// TestClientRoundTripAndReceiptRead verifies unchanged content, authentication and a body-free read-only status request.
func TestClientRoundTripAndReceiptRead(t *testing.T) {
	g := clientGroup(t)
	ack := domain.Acknowledgment{OriginNodeID: g.OriginNodeID, GroupID: g.ID, Digest: g.Digest, State: domain.Received}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+credential() {
			t.Error("missing peer authentication")
		}
		if r.Method == "POST" {
			var actual domain.Group
			if err := json.NewDecoder(r.Body).Decode(&actual); err != nil || actual.Validate() != nil || actual.Digest != g.Digest || actual.OriginNodeID != fixtureNode || string(actual.Changes[0].Fields["updated_at"]) != "1.00" {
				t.Error("original group changed in transit")
			}
			w.WriteHeader(202)
		} else if r.Method != "GET" || r.URL.Path != "/v1/sync/groups/"+g.OriginNodeID+"/"+g.ID || r.ContentLength != 0 {
			t.Error("invalid read-only receipt request")
		}
		_ = json.NewEncoder(w).Encode(ack)
	}))
	defer server.Close()
	// Set Content-Type before WriteHeader in the actual server wrapper.
	wrapped := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		server.Config.Handler.ServeHTTP(w, r)
	}))
	defer wrapped.Close()
	client := New(true)
	defer client.Close()
	for _, poll := range []bool{false, true} {
		got, err := client.Exchange(context.Background(), app.Connection{Endpoint: wrapped.URL, Credential: credential()}, g, poll)
		if err != nil || got != ack {
			t.Fatalf("peer exchange failed: %v", err)
		}
	}
}

// TestClientRejectsUntrustedReplies bounds bodies and rejects ambiguous or mismatched acknowledgments.
func TestClientRejectsUntrustedReplies(t *testing.T) {
	g := clientGroup(t)
	ack, _ := json.Marshal(domain.Acknowledgment{OriginNodeID: g.OriginNodeID, GroupID: g.ID, Digest: g.Digest, State: domain.Received})
	for name, reply := range map[string]string{
		"wrong digest": strings.Replace(string(ack), g.Digest, strings.Repeat("0", 64), 1),
		"duplicate":    strings.Replace(string(ack), `"state":"received"`, `"state":"received","state":"applied"`, 1),
		"case alias":   strings.Replace(string(ack), `"state"`, `"State"`, 1),
		"trailing":     string(ack) + `{}`, "oversized": strings.Repeat("x", 4097),
	} {
		t.Run(name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(202)
				_, _ = w.Write([]byte(reply))
			}))
			defer server.Close()
			client := New(true)
			defer client.Close()
			_, err := client.Exchange(context.Background(), app.Connection{Endpoint: server.URL, Credential: credential()}, g, false)
			expectFailure(t, err, "INVALID_ACKNOWLEDGMENT", false)
		})
	}
}

// TestClientWaitingRedirectTLSAndCancellation verifies availability classification and credential transport boundaries.
func TestClientWaitingRedirectTLSAndCancellation(t *testing.T) {
	g := clientGroup(t)
	client := New(true)
	defer client.Close()
	for _, status := range []int{408, 429, 500, 503} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Retry-After", "60")
			w.WriteHeader(status)
		}))
		_, err := client.Exchange(context.Background(), app.Connection{Endpoint: server.URL, Credential: credential()}, g, false)
		server.Close()
		expectFailure(t, err, "PEER_UNAVAILABLE", true)
		var failure *app.DeliveryFailure
		_ = errors.As(err, &failure)
		if failure.RetryAfter != time.Minute {
			t.Fatal("server backpressure ignored")
		}
	}
	redirected := false
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { redirected = true }))
	defer target.Close()
	redirect := httptest.NewServer(http.RedirectHandler(target.URL, 307))
	defer redirect.Close()
	_, err := client.Exchange(context.Background(), app.Connection{Endpoint: redirect.URL, Credential: credential()}, g, false)
	expectFailure(t, err, "PEER_REQUEST_REJECTED", false)
	if redirected {
		t.Fatal("redirect leaked authentication")
	}
	tlsServer := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(202)
		_ = json.NewEncoder(w).Encode(domain.Acknowledgment{OriginNodeID: g.OriginNodeID, GroupID: g.ID, Digest: g.Digest, State: domain.Applied})
	}))
	defer tlsServer.Close()
	_, err = client.Exchange(context.Background(), app.Connection{Endpoint: tlsServer.URL, Credential: credential()}, g, false)
	expectFailure(t, err, "PEER_UNREACHABLE", true)
	trusted := New(false)
	defer trusted.Close()
	trusted.transport.TLSClientConfig.RootCAs = x509.NewCertPool()
	trusted.transport.TLSClientConfig.RootCAs.AddCert(tlsServer.Certificate())
	if _, err := trusted.Exchange(context.Background(), app.Connection{Endpoint: tlsServer.URL, Credential: credential()}, g, false); err != nil {
		t.Fatal("verified TLS rejected")
	}
	_, err = trusted.Exchange(context.Background(), app.Connection{Endpoint: target.URL, Credential: credential()}, g, false)
	expectFailure(t, err, "PEER_TLS_REQUIRED", false)
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = client.Exchange(canceled, app.Connection{Endpoint: target.URL, Credential: credential()}, g, false)
	expectFailure(t, err, "PEER_UNREACHABLE", true)
}

// TestEndpointRejectsAmbiguousTargets keeps protocol credentials out of arbitrary URL destinations and paths.
func TestEndpointRejectsAmbiguousTargets(t *testing.T) {
	client := New(true)
	defer client.Close()
	for _, raw := range []string{"http://user:password@localhost", "http://localhost?secret=x", "http://localhost/other", "http://localhost#fragment", "http://localhost:70000", "file:///tmp/x", "http://localhost/%2f"} {
		if _, err := client.endpoint(raw); err == nil {
			t.Fatalf("ambiguous endpoint accepted: %s", raw)
		}
	}
}

package peerhttp

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	app "github.com/jawimanagement/log-services/internal/application/peersync"
	domain "github.com/jawimanagement/log-services/internal/domain/peersync"
)

const testNode = "01M80TQZZWD6H6T8Q3KF7XHY39"
const testID = "01M80TQZZWD6H6T8Q3KF7XHY30"

// testGroup creates a structurally valid, sealed schedule execution patch.
func testGroup(t *testing.T) domain.Group {
	t.Helper()
	g := domain.Group{ProtocolVersion: 1, PayloadVersion: 1, ID: testID, OriginNodeID: testNode, OriginTransactionID: "pg:123", EventID: testID, Sequence: 1,
		Changes: []domain.Change{{ID: testID, Entity: domain.Entity{Kind: "match_schedule", ID: testID}, Arena: 1, Scope: domain.Execution, Operation: domain.Patch,
			Version: domain.Version{OwnerNodeID: testNode, Epoch: 1, Expected: 0, Result: 1}, Fields: map[string]json.RawMessage{"status": json.RawMessage(`"running"`)}}}}
	var err error
	g.Digest, err = g.ContentDigest()
	if err != nil {
		t.Fatal(err)
	}
	return g
}

// testAuth verifies fixture secrets without retaining the caller-owned sensitive slice.
type testAuth struct{ failure error }

// Authenticate simulates the authentication boundary without importing PostgreSQL into handler tests.
func (a testAuth) Authenticate(_ context.Context, id string, secret []byte) (app.Principal, error) {
	if a.failure != nil {
		return app.Principal{}, a.failure
	}
	if id != testNode || !bytes.Equal(secret, bytes.Repeat([]byte{7}, 32)) {
		return app.Principal{}, &app.Failure{Code: "UNAUTHENTICATED"}
	}
	return app.Principal{NodeID: testNode, CredentialRevisionID: id}, nil
}

// testReceiver records only invocation counts, never source payloads or bearer credentials.
type testReceiver struct {
	calls   int
	failure error
}

// Receive returns a matching durable receipt or an injected safe/unsafe failure.
func (s *testReceiver) Receive(_ context.Context, _ app.Principal, g domain.Group) (domain.Acknowledgment, error) {
	s.calls++
	if s.failure != nil {
		return domain.Acknowledgment{}, s.failure
	}
	if err := app.ValidateIncoming(g); err != nil {
		return domain.Acknowledgment{}, err
	}
	return domain.Acknowledgment{OriginNodeID: g.OriginNodeID, GroupID: g.ID, Digest: g.Digest, State: domain.Received}, nil
}

// request sends one fixture request with a canonical token and explicit content type.
func request(handler http.Handler, body string) *httptest.ResponseRecorder {
	r := httptest.NewRequest("POST", "/v1/sync/groups", strings.NewReader(body))
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Authorization", "Bearer "+testNode+"."+base64.RawURLEncoding.EncodeToString(bytes.Repeat([]byte{7}, 32)))
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, r)
	return w
}

// TestReceiverStrictJSON rejects ambiguity before any durable acceptance can occur.
func TestReceiverStrictJSON(t *testing.T) {
	data, err := json.Marshal(testGroup(t))
	if err != nil {
		t.Fatal(err)
	}
	body := string(data)
	cases := map[string]string{
		"duplicate root":         strings.Replace(body, `"protocol_version":1`, `"protocol_version":1,"protocol_version":1`, 1),
		"case alias":             strings.Replace(body, `"event_id"`, `"Event_ID"`, 1),
		"unknown root":           strings.Replace(body, `"protocol_version":1`, `"unexpected":1,"protocol_version":1`, 1),
		"unknown version member": strings.Replace(body, `"epoch":1`, `"epoch":1,"unknown":true`, 1),
		"duplicate patch":        strings.Replace(body, `"status":"running"`, `"status":"running","status":"pending"`, 1),
		"trailing value":         body + ` {}`,
		"null number":            strings.Replace(body, `"arena":1`, `"arena":null`, 1),
		"missing member":         strings.Replace(body, `"arena":1,`, ``, 1),
		"unsupported version":    strings.Replace(body, `"protocol_version":1`, `"protocol_version":2`, 1),
		"tampered digest":        strings.Replace(body, `"status":"running"`, `"status":"finished"`, 1),
	}
	for name, invalid := range cases {
		t.Run(name, func(t *testing.T) {
			receiver := &testReceiver{}
			w := request(Handler(testAuth{}, receiver), invalid)
			if w.Code != 400 {
				t.Fatalf("got %d: %s", w.Code, w.Body.String())
			}
			if name != "unsupported version" && name != "tampered digest" && receiver.calls != 0 {
				t.Fatal("malformed transport reached receiver")
			}
		})
	}
	receiver := &testReceiver{}
	w := request(Handler(testAuth{}, receiver), body)
	if w.Code != 202 || receiver.calls != 1 || w.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("valid request rejected: %d %s", w.Code, w.Body.String())
	}
	if strings.Contains(w.Body.String(), "running") {
		t.Fatal("receipt leaked source payload")
	}
}

// TestReceiverBoundaryErrors verifies authentication, resource bounds and sanitized failure responses.
func TestReceiverBoundaryErrors(t *testing.T) {
	data, _ := json.Marshal(testGroup(t))
	for _, test := range []struct {
		code   string
		status int
	}{{"UNAUTHENTICATED", 401}, {"FORBIDDEN", 403}, {"IDENTITY_CONFLICT", 409}} {
		w := request(Handler(testAuth{}, &testReceiver{failure: &app.Failure{Code: test.code}}), string(data))
		if w.Code != test.status {
			t.Fatal("incorrect safe failure status")
		}
	}
	w := request(Handler(testAuth{failure: errors.New("password=do-not-leak")}, &testReceiver{}), string(data))
	if w.Code != 503 || strings.Contains(w.Body.String(), "password") {
		t.Fatal("raw authentication error leaked")
	}
	w = request(Handler(testAuth{}, &testReceiver{}), strings.Repeat(" ", MaxBodyBytes+1))
	if w.Code != 413 {
		t.Fatal("oversized body accepted")
	}
	r := httptest.NewRequest("GET", "/v1/status", nil)
	w = httptest.NewRecorder()
	Handler(testAuth{}, &testReceiver{}).ServeHTTP(w, r)
	if w.Code != 404 {
		t.Fatal("private management route exposed through peer listener")
	}
}

// TestAdmissionIsBounded verifies fixed concurrency and rate limits without sleeps or unbounded peer maps.
func TestAdmissionIsBounded(t *testing.T) {
	a := &admission{tokens: 64, active: make(chan struct{}, 4)}
	for range 4 {
		if !a.admit(a.last) {
			t.Fatal("initial admission denied")
		}
	}
	if a.admit(a.last) {
		t.Fatal("unbounded concurrency")
	}
	for range 4 {
		<-a.active
	}
	a.tokens = 0
	if a.admit(a.last) {
		t.Fatal("rate limit bypassed")
	}
}

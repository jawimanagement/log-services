package peerhttp

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	app "github.com/jawimanagement/log-services/internal/application/peersync"
	domain "github.com/jawimanagement/log-services/internal/domain/peersync"
)

// idleFeed records admission without retaining a connection or mutating business data while a long poll waits.
type idleFeed struct {
	reads   atomic.Int64
	started chan struct{}
}

// Read returns an authorized empty generation so the real handler exercises its bounded polling/cancellation path.
func (f *idleFeed) Read(_ context.Context, _ app.Principal, cursor domain.Cursor, _ app.PageLimit) (domain.FeedPage, error) {
	f.reads.Add(1)
	if f.started != nil {
		select {
		case f.started <- struct{}{}:
		default:
		}
	}
	return domain.FeedPage{Groups: []domain.Group{}, Next: cursor}, nil
}

// AcknowledgeFeed echoes only the typed fixture receipt; actual authorization is covered by PostgreSQL tests.
func (*idleFeed) AcknowledgeFeed(_ context.Context, _ app.Principal, receipt domain.FeedReceipt) (domain.FeedReceipt, error) {
	return receipt, nil
}

// feedURL supplies every version-one parameter without requiring a user database or actual cloud endpoint.
func feedURL() string {
	return "/v1/sync/feed?subscription_id=" + testID + "&generation=1&after=0&groups=32&bytes=" + strconv.Itoa(domain.MaxFeedBytes) + "&wait=4"
}

// authenticatedRequest sets only deterministic fixture authentication material.
func authenticatedRequest(ctx context.Context, method, target string, body []byte) *http.Request {
	request, _ := http.NewRequestWithContext(ctx, method, target, bytes.NewReader(body))
	request.Header.Set("Authorization", "Bearer "+testNode+"."+base64.RawURLEncoding.EncodeToString(bytes.Repeat([]byte{7}, 32)))
	if method == http.MethodPost {
		request.Header.Set("Content-Type", "application/json")
	}
	return request
}

// TestCloudLongPollAdmissionAndCancellation reserves capacity for uploads and releases canceled polls promptly.
func TestCloudLongPollAdmissionAndCancellation(t *testing.T) {
	feed := &idleFeed{started: make(chan struct{}, 8)}
	server := httptest.NewServer(Handler(testAuth{}, &testReceiver{}, feed))
	defer server.Close()
	finished := make(chan error, 2)
	for range 2 {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		request := authenticatedRequest(ctx, http.MethodGet, server.URL+feedURL(), nil)
		go func() {
			response, err := server.Client().Do(request)
			if response != nil {
				_ = response.Body.Close()
			}
			finished <- err
		}()
		select {
		case <-feed.started:
		case <-time.After(2 * time.Second):
			t.Fatal("long poll was not admitted")
		}
		// Keep cancellation available until both occupied feed slots have been checked.
		t.Cleanup(cancel)
	}
	response, err := server.Client().Do(authenticatedRequest(t.Context(), http.MethodGet, server.URL+feedURL(), nil))
	if err != nil {
		t.Fatal(err)
	}
	_ = response.Body.Close()
	if response.StatusCode != http.StatusTooManyRequests {
		t.Fatal("long polls consumed unlimited receiver capacity")
	}
	body, _ := json.Marshal(testGroup(t))
	response, err = server.Client().Do(authenticatedRequest(t.Context(), http.MethodPost, server.URL+"/v1/sync/groups", body))
	if err != nil {
		t.Fatal(err)
	}
	_ = response.Body.Close()
	if response.StatusCode != http.StatusAccepted {
		t.Fatal("idle feed requests starved ordinary uploads")
	}
	// Closing client connections cancels both server request contexts; no four-second drain is required.
	server.CloseClientConnections()
	for range 2 {
		select {
		case <-finished:
		case <-time.After(2 * time.Second):
			t.Fatal("canceled long poll failed to drain")
		}
	}
}

// TestCloudReadRejectsAmbiguousQueries rejects extra/repeated/case-mismatched cursor parameters before storage access.
func TestCloudReadRejectsAmbiguousQueries(t *testing.T) {
	for _, query := range []string{
		"subscription_id=" + testID + "&generation=1&after=0&groups=32&bytes=4194304&wait=0&after=1",
		"subscription_id=" + testID + "&generation=01&after=0&groups=32&bytes=4194304&wait=0",
		"subscription_id=" + testID + "&generation=1&After=0&groups=32&bytes=4194304&wait=0",
	} {
		feed := &idleFeed{}
		handler := Handler(testAuth{}, &testReceiver{}, feed)
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, authenticatedRequest(t.Context(), http.MethodGet, "http://localhost/v1/sync/feed?"+query, nil))
		if recorder.Code != http.StatusBadRequest || feed.reads.Load() != 0 {
			t.Fatal("ambiguous query reached feed storage")
		}
	}
}

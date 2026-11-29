package peerclient

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	app "github.com/jawimanagement/log-services/internal/application/peersync"
	domain "github.com/jawimanagement/log-services/internal/domain/peersync"
)

// TestCloudTransportRejectsForgedCursorsAndPublicPlaintext validates response identity before local cursor advancement.
func TestCloudTransportRejectsForgedCursorsAndPublicPlaintext(t *testing.T) {
	cursor := domain.Cursor{SubscriptionID: fixtureID, Generation: 1, Position: "0"}
	group := clientGroup(t)
	page := domain.FeedPage{Groups: []domain.Group{group}, Next: domain.Cursor{SubscriptionID: fixtureID, Generation: 1, Position: "1"}}
	raw, _ := json.Marshal(page)
	for _, body := range []string{
		strings.Replace(string(raw), `"position":"1"`, `"position":"2"`, 1),
		strings.Replace(string(raw), `"generation":1`, `"generation":2`, 1),
		strings.Replace(string(raw), `"snapshot_required":false`, `"snapshot_required":false,"snapshot_required":true`, 1),
	} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(body))
		}))
		client := New(true)
		_, err := client.ReadFeed(context.Background(), app.Connection{Endpoint: server.URL, Credential: credential()}, cursor)
		client.Close()
		server.Close()
		expectFailure(t, err, "INVALID_FEED_PAGE", false)
	}
	client := New(true)
	defer client.Close()
	_, err := client.ReadFeed(context.Background(), app.Connection{Endpoint: "http://example.invalid", Credential: credential()}, cursor)
	expectFailure(t, err, "CLOUD_TLS_REQUIRED", false)
}

// TestCloudTransportPreservesSnapshotDiagnosis exposes only allowlisted recovery categories from a rejected receipt.
func TestCloudTransportPreservesSnapshotDiagnosis(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(409)
		_, _ = w.Write([]byte(`{"code":"SNAPSHOT_REQUIRED","private":"do-not-persist"}`))
	}))
	defer server.Close()
	client := New(true)
	defer client.Close()
	receipt := domain.FeedReceipt{Received: domain.Cursor{SubscriptionID: fixtureID, Generation: 1, Position: "0"}, Applied: domain.Cursor{SubscriptionID: fixtureID, Generation: 1, Position: "0"}}
	_, err := client.AcknowledgeFeed(context.Background(), app.Connection{Endpoint: server.URL, Credential: credential()}, receipt)
	expectFailure(t, err, "SNAPSHOT_REQUIRED", false)
}

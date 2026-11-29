package main

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

// TestAwaitLocalNodeOpensAfterConfiguration keeps peer routes closed until the node exists, then stays open.
func TestAwaitLocalNodeOpensAfterConfiguration(t *testing.T) {
	configured := false
	calls := 0
	handler := awaitLocalNode(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusTeapot) }), func(context.Context) error {
		calls++
		if !configured {
			return errors.New("missing")
		}
		return nil
	})
	serve := func() int {
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/v1/sync/identity", nil))
		return response.Code
	}
	if serve() != http.StatusServiceUnavailable || serve() != http.StatusServiceUnavailable || calls != 1 {
		t.Fatalf("unconfigured node was not gated or rechecked too often (calls=%d)", calls)
	}
	configured = true
	time.Sleep(2100 * time.Millisecond)
	if serve() != http.StatusTeapot || serve() != http.StatusTeapot || calls != 2 {
		t.Fatalf("configured node stayed closed or kept checking (calls=%d)", calls)
	}
}

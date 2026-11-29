package main

import (
	"context"
	"net/http"
	"sync"
	"time"
)

// awaitLocalNode serves 503 NODE_NOT_CONFIGURED until the operator has configured this installation's node.
// A fresh installation can therefore start with its listener enabled and be configured through the management
// API; readiness is rechecked at most every two seconds and then cached for the process lifetime.
func awaitLocalNode(next http.Handler, ready func(context.Context) error) http.Handler {
	var mu sync.Mutex
	var configured bool
	var checked time.Time
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		if !configured && time.Since(checked) >= 2*time.Second {
			checked = time.Now()
			ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
			configured = ready(ctx) == nil
			cancel()
		}
		open := configured
		mu.Unlock()
		if !open {
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("Cache-Control", "no-store")
			w.Header().Set("Retry-After", "5")
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"error":"NODE_NOT_CONFIGURED"}`))
			return
		}
		next.ServeHTTP(w, r)
	})
}

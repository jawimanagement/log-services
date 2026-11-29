package postgres

import (
	"context"
	"log/slog"
	"sync"
	"time"

	app "github.com/jawimanagement/log-services/internal/application/peersync"
)

// ForwardRuntime owns one bounded sender loop independently of source capture and direct database delivery.
type ForwardRuntime struct {
	worker app.Forwarder
	store  *Store
	logger *slog.Logger
	mu     sync.RWMutex
	ready  bool
	done   chan struct{}
}

// NewForwardRuntime is inert until Start; node identity must already be provisioned by the operator.
func NewForwardRuntime(store *Store, delivery app.ForwardDelivery, workerID string, logger *slog.Logger) *ForwardRuntime {
	return &ForwardRuntime{worker: app.Forwarder{Ledger: store, Delivery: delivery, WorkerID: workerID}, store: store, logger: logger, done: make(chan struct{})}
}

// Start sends one request at a time. Each tick drains ready deliveries for up to ~900 ms (at most 200), so a
// backlog moves at network speed instead of one delivery per second; idle ticks cost one claim query.
func (r *ForwardRuntime) Start(ctx context.Context) {
	go func() {
		defer close(r.done)
		defer r.report(false)
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		last := "" // Repeated identical conditions (for example an unconfigured node) are logged once.
		for {
			work, cancel := context.WithTimeout(ctx, 12*time.Second)
			err := r.store.PeerReceiverReady(work) // Sending also requires one explicit stable local identity.
			deadline := time.Now().Add(900 * time.Millisecond)
			for steps := 0; err == nil && steps < 200 && time.Now().Before(deadline); steps++ {
				var claimed bool
				if claimed, err = r.worker.Step(work); !claimed {
					break
				}
			}
			cancel()
			r.report(err == nil)
			if err != nil && ctx.Err() == nil {
				if message := databaseError("peer forwarding storage", err).Error(); message != last {
					r.logger.Error("peer_forwarding_unavailable", "error", message)
					last = message
				}
			} else if err == nil && last != "" {
				r.logger.Info("peer_forwarding_recovered")
				last = ""
			}
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
}

// report synchronizes liveness independently of per-destination connectivity and operator pause.
func (r *ForwardRuntime) report(ready bool) {
	r.mu.Lock()
	r.ready = ready
	r.mu.Unlock()
}

// Health reports storage/configuration availability; offline peers retain their own durable waiting state.
func (r *ForwardRuntime) Health() (bool, string) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if !r.ready {
		return false, "Peer forwarding requires available service storage and a configured local node"
	}
	return true, ""
}

// Wait joins admitted requests before callers close transport or database resources.
func (r *ForwardRuntime) Wait() { <-r.done }

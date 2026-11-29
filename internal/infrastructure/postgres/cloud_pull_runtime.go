package postgres

import (
	"context"
	"log/slog"
	"sync"
	"time"

	app "github.com/jawimanagement/log-services/internal/application/peersync"
)

// PullRuntime owns one outbound retrieval/receipt loop independently of source capture and LAN sending.
type PullRuntime struct {
	store  *Store
	worker app.Puller
	logger *slog.Logger
	mu     sync.RWMutex
	ready  bool
	done   chan struct{}
}

// NewPullRuntime is inert until Start; configuration, identity and reviewed baselines must exist first.
func NewPullRuntime(store *Store, remote app.PullRemote, worker string, logger *slog.Logger) *PullRuntime {
	return &PullRuntime{store: store, worker: app.Puller{Ledger: store, Remote: remote, Worker: worker}, logger: logger, done: make(chan struct{})}
}

// Start bounds each unit while allowing scoring/application workers to continue during cloud outages.
func (r *PullRuntime) Start(ctx context.Context) {
	go func() {
		defer close(r.done)
		defer r.report(false)
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			work, cancel := context.WithTimeout(ctx, 12*time.Second)
			err := r.store.PullReady(work)
			if err == nil {
				err = r.worker.Once(work)
			}
			cancel()
			r.report(err == nil)
			if err != nil && ctx.Err() == nil {
				r.logger.Error("cloud_pull_unavailable", "error", databaseError("cloud retrieval storage", err).Error())
			}
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
}

// report changes operational readiness without confusing a remote outage with a dead local process.
func (r *PullRuntime) report(ready bool) { r.mu.Lock(); r.ready = ready; r.mu.Unlock() }

// Health reports local storage/capability availability; per-cloud backlog/errors stay in durable state.
func (r *PullRuntime) Health() (bool, string) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if !r.ready {
		return false, "Cloud retrieval requires available storage and a configured centralized node"
	}
	return true, ""
}

// Wait joins requests before callers close transport/database resources during shutdown.
func (r *PullRuntime) Wait() { <-r.done }

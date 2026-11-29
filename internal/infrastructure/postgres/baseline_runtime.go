package postgres

import (
	"context"
	"log/slog"
	"sync"
	"time"

	app "github.com/jawimanagement/log-services/internal/application/peersync"
	"github.com/jawimanagement/log-services/internal/infrastructure/config"
)

// SnapshotRuntime owns a separate bounded source pool and one recovery stage at a time.
type SnapshotRuntime struct {
	store        *Store
	settings     config.Database
	remote       app.BaselineRemote
	worker, node string
	pull         bool
	logger       *slog.Logger
	mu           sync.RWMutex
	ready        bool
	done         chan struct{}
}

// NewSnapshotRuntime remains inert until Start and requires explicit immutable startup opt-in.
func NewSnapshotRuntime(store *Store, settings config.Database, remote app.BaselineRemote, worker, node string, pull bool, logger *slog.Logger) *SnapshotRuntime {
	settings.MaxConnections = 2
	return &SnapshotRuntime{store: store, settings: settings, remote: remote, worker: worker, node: node, pull: pull, logger: logger, done: make(chan struct{})}
}

// Start initializes source metadata, processes bounded artifacts and closes its pool only after the worker stops.
func (r *SnapshotRuntime) Start(ctx context.Context) {
	go func() {
		defer close(r.done)
		var source *Store
		defer func() {
			if source != nil {
				source.Close()
			}
			r.report(false)
		}()
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			work, cancel := context.WithTimeout(ctx, 90*time.Second)
			var err error
			if source == nil {
				source, err = Open(work, r.settings)
				if err == nil {
					err = source.preparePeerApplication(work)
				}
				if err != nil && source != nil {
					source.Close()
					source = nil
				}
			}
			if err == nil {
				err = r.store.verifyApplicationIdentity(work, r.node)
			}
			if err == nil {
				err = source.PeerApplicationReady(work, r.node)
			}
			if err == nil && r.store.CloudFeedEnabled {
				err = r.store.buildSnapshot(work, source)
			}
			if err == nil && r.pull {
				err = (app.Bootstrapper{Ledger: r.store, Remote: r.remote, Scoring: source, Worker: r.worker}).Once(work)
			}
			if err == nil {
				err = r.store.RetainPeerHistory(work)
			}
			cancel()
			r.report(err == nil)
			if err != nil && ctx.Err() == nil {
				r.logger.Error("snapshot_storage_unavailable", "error", databaseError("snapshot recovery", err).Error())
			}
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
}

// report exposes operational readiness without including row content or credential details.
func (r *SnapshotRuntime) report(ready bool) { r.mu.Lock(); r.ready = ready; r.mu.Unlock() }

// Health separates local recovery availability from individual offline peer attempts.
func (r *SnapshotRuntime) Health() (bool, string) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if !r.ready {
		return false, "Snapshot recovery requires available scoring storage and matching node identity"
	}
	return true, ""
}

// Wait joins accepted work before main closes transport and service database resources.
func (r *SnapshotRuntime) Wait() { <-r.done }

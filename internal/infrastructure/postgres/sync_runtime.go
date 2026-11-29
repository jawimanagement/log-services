package postgres

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jawimanagement/log-services/internal/application/integrations"
	peerapp "github.com/jawimanagement/log-services/internal/application/peersync"
	"github.com/jawimanagement/log-services/internal/application/synchronization"
	"github.com/jawimanagement/log-services/internal/infrastructure/config"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/riverqueue/river/rivertype"
)

const cleanupTimeout = 5 * time.Second
const sourceWriteLock = 684261935

// DeliveryArgs schedules one destination's complete source transaction without embedding source data.
type DeliveryArgs struct {
	DatabaseID  string `json:"database_id"`
	RevisionID  string `json:"revision_id"`
	Transaction string `json:"transaction"`
}

// Kind selects the durable transaction delivery handler.
func (DeliveryArgs) Kind() string { return "scoring_transaction" }

// BootstrapArgs binds initialization to the revision explicitly confirmed by the operator.
type BootstrapArgs struct {
	DatabaseID string `json:"database_id"`
	RevisionID string `json:"revision_id"`
}

// Kind selects the bootstrap handler independently of global processing pause.
func (BootstrapArgs) Kind() string { return "scoring_bootstrap" }

// Runtime owns bounded source connections, a single durable River worker and one process lease.
type Runtime struct {
	// PeerApplicationEnabled is immutable startup configuration; set it before Start.
	PeerApplicationEnabled bool
	store, source          *Store
	sourceConfig           config.Database
	vault                  integrations.Secrets
	sourceID, workerID     string
	logger                 *slog.Logger
	scheduler              *river.Client[pgx.Tx]
	schedulerMu            sync.RWMutex
	coordinator            *pgx.Conn
	operations             sync.Mutex
	health                 sync.RWMutex
	ready                  bool
	issue                  string
	done                   chan struct{}
}

// NewRuntime creates an inert runtime; Start initializes dependencies asynchronously.
func NewRuntime(store *Store, settings config.Database, vault integrations.Secrets, sourceID, workerID string, logger *slog.Logger) *Runtime {
	settings.MaxConnections = 2
	return &Runtime{store: store, sourceConfig: settings, vault: vault, sourceID: sourceID, workerID: workerID, logger: logger, done: make(chan struct{}), issue: "Starting delivery runtime"}
}

// Health separates available execution from the operator's persisted preference.
func (r *Runtime) Health() (bool, string) {
	r.health.RLock()
	defer r.health.RUnlock()
	return r.ready, r.issue
}

// report publishes safe operational state without row contents or credentials.
func (r *Runtime) report(ready bool, issue string) {
	r.health.Lock()
	r.ready = ready
	r.issue = issue
	r.health.Unlock()
}

// Start retries source readiness and keeps ingestion bounded; management remains available on failure.
func (r *Runtime) Start(ctx context.Context) {
	go func() {
		defer close(r.done)
		defer func() {
			if client := r.schedulerClient(); client != nil {
				stop, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				_ = client.StopAndCancel(stop)
			}
			if r.source != nil {
				r.source.Close()
			}
			if r.coordinator != nil {
				closing, cancel := context.WithTimeout(context.Background(), time.Second)
				defer cancel()
				_ = r.coordinator.Close(closing)
			}
		}()
		ticker := time.NewTicker(2 * time.Second)
		defer ticker.Stop()
		for {
			work, cancel := context.WithTimeout(ctx, 15*time.Second)
			err := r.tick(work, ctx)
			cancel()
			if err != nil {
				r.report(false, "Source capture or delivery storage is unavailable; check the service logs and scoring migrations")
				r.logger.Error("synchronization_unavailable", "error", databaseError("synchronization", err).Error())
			} else {
				r.report(true, "")
			}
			select {
			case <-ctx.Done():
				r.report(false, "Delivery runtime stopped")
				return
			case <-ticker.C:
			}
		}
	}()
}

// Wait allows command shutdown to release workers before closing the service pool.
func (r *Runtime) Wait() { <-r.done }

// tick initializes the runtime once and drains committed source groups only while enabled.
func (r *Runtime) tick(ctx, process context.Context) error {
	if r.source == nil {
		source, err := Open(ctx, r.sourceConfig)
		if err != nil {
			return err
		}
		if r.PeerApplicationEnabled {
			if err := source.preparePeerApplication(ctx); err != nil {
				source.Close()
				return err
			}
		}
		if err := source.verifyOptionalPeer(ctx); err != nil {
			source.Close()
			return err
		}
		// Peer-only installations also ingest local audit effects; no destination is required.
		if err := r.store.EnsureSource(ctx, r.sourceID, r.sourceConfig.Name); err != nil {
			source.Close()
			return err
		}
		r.source = source
	}
	var installed bool
	if err := r.source.pool.QueryRow(ctx, `SELECT to_regclass('log_service_source_changes') IS NOT NULL AND to_regprocedure('log_service_capture_change()') IS NOT NULL`).Scan(&installed); err != nil || !installed {
		if err != nil {
			return err
		}
		return errors.New("scoring synchronization migration is required")
	}
	if r.schedulerClient() == nil {
		lease, err := pgx.ConnectConfig(ctx, r.store.pool.Config().ConnConfig.Copy())
		if err != nil {
			return err
		}
		var acquired bool
		if err = lease.QueryRow(ctx, `SELECT pg_try_advisory_lock(hashtextextended(current_database()||current_schema()||':delivery-runtime',0))`).Scan(&acquired); err != nil || !acquired {
			_ = lease.Close(ctx)
			// Scoped per service schema like the other runtime locks, so co-hosted installations do not block each other.
			return errors.New("another delivery runtime owns this service database")
		}
		r.coordinator = lease
		workers := river.NewWorkers()
		river.AddWorker(workers, &deliveryWorker{runtime: r})
		river.AddWorker(workers, &bootstrapWorker{runtime: r})
		client, err := river.NewClient(riverpgxv5.New(r.store.pool), &river.Config{Schema: r.store.schema, Workers: workers, Queues: map[string]river.QueueConfig{river.QueueDefault: {MaxWorkers: 1}}, Logger: r.logger, JobTimeout: 30 * time.Second, RescueStuckJobsAfter: 3 * time.Minute, FetchPollInterval: time.Second, FetchCooldown: time.Second})
		if err != nil {
			_ = lease.Close(ctx)
			r.coordinator = nil
			return err
		}
		r.setScheduler(client)
		if err := client.Start(process); err != nil {
			r.setScheduler(nil)
			_ = lease.Close(ctx)
			r.coordinator = nil
			return err
		}
		r.setScheduler(client)
	}
	if err := r.coordinator.Ping(ctx); err != nil {
		stop, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		if client := r.schedulerClient(); client != nil {
			_ = client.StopAndCancel(stop)
		}
		cancel()
		closing, closeCancel := context.WithTimeout(context.Background(), time.Second)
		_ = r.coordinator.Close(closing)
		closeCancel()
		r.setScheduler(nil)
		r.coordinator = nil
		return errors.New("delivery process lease was lost")
	}
	if !r.operations.TryLock() {
		return nil
	}
	defer r.operations.Unlock()
	pipeline := synchronization.Service{Source: r.source, Ledger: r}
	control, err := r.store.Control(ctx)
	if err != nil {
		return err
	}
	if control.Enabled {
		local := peerapp.LocalCapture{OriginNodeID: r.sourceID, Source: r.source, Ledger: r.store}
		if err := local.Drain(ctx); err != nil {
			return err
		}
		if r.PeerApplicationEnabled {
			if err := r.source.PeerApplicationReady(ctx, r.sourceID); err != nil {
				return err
			}
			if err := r.store.verifyApplicationIdentity(ctx, r.sourceID); err != nil {
				return err
			}
			if err := r.store.PeerApplicationStreamsReady(ctx); err != nil {
				return err
			}
			incoming := peerapp.Application{Ledger: r.store, Scoring: r.source}
			if err := incoming.Drain(ctx); err != nil {
				return err
			}
		}
		if err := pipeline.Ingest(ctx); err != nil {
			return err
		}
		if err := r.store.PublishCloud(ctx); err != nil {
			return err
		}
		if err := r.reconcile(ctx); err != nil {
			return err
		}
	}
	return pipeline.Acknowledge(ctx)
}

// allowed excludes identity, audit and service infrastructure from routed business changes.
func (r *Runtime) allowed(table string) bool {
	for _, name := range []string{"athletes", "category", "age_group", "weight_class", "weight", "events", "contingent", "participant", "participant_team", "draw", "match_schedule", "match_schedule_calls", "weight_verification", "weight_verification_calls", "scores", "final_score", "winner"} {
		if table == name {
			return true
		}
	}
	return false
}

// enqueue atomically schedules work with application state and deduplicates active job identities.
func (r *Runtime) enqueue(ctx context.Context, tx pgx.Tx, args river.JobArgs) error {
	client := r.schedulerClient()
	if client == nil {
		return &integrations.Error{Status: 503, Code: "DELIVERY_UNAVAILABLE", Message: "Delivery scheduler is unavailable"}
	}
	_, err := client.InsertTx(ctx, tx, args, &river.InsertOpts{MaxAttempts: 25, UniqueOpts: river.UniqueOpts{ByArgs: true, ByState: []rivertype.JobState{rivertype.JobStateAvailable, rivertype.JobStatePending, rivertype.JobStateRunning, rivertype.JobStateRetryable, rivertype.JobStateScheduled}}})
	return err
}

// reconcile repairs scheduler gaps after a crash without changing the application's attempt budget.
func (r *Runtime) reconcile(ctx context.Context) error {
	tx, err := r.store.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer rollback(tx)
	rows, err := tx.Query(ctx, `SELECT DISTINCT d.database_id,d.revision_id,r.source_transaction FROM log_service_deliveries d JOIN log_service_log_receipts r ON r.id=d.receipt_id WHERE r.source_id=$1 AND d.status IN ('queued','retry_waiting','processing') LIMIT 100`, r.sourceID)
	if err != nil {
		return err
	}
	args := []DeliveryArgs{}
	for rows.Next() {
		var a DeliveryArgs
		if err := rows.Scan(&a.DatabaseID, &a.RevisionID, &a.Transaction); err != nil {
			rows.Close()
			return err
		}
		args = append(args, a)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	for _, a := range args {
		if err := r.enqueue(ctx, tx, a); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}

type deliveryWorker struct {
	river.WorkerDefaults[DeliveryArgs]
	runtime *Runtime
}

// Work delegates pause, ordering, attempt fencing and target idempotency to the delivery use case.
func (w *deliveryWorker) Work(ctx context.Context, job *river.Job[DeliveryArgs]) error {
	return w.runtime.deliver(ctx, job.Args)
}

type bootstrapWorker struct {
	river.WorkerDefaults[BootstrapArgs]
	runtime *Runtime
}

// Timeout bounds the source write pause and target bootstrap transaction.
func (w *bootstrapWorker) Timeout(*river.Job[BootstrapArgs]) time.Duration { return 2 * time.Minute }

// Work initializes a destination once; failures stay visible and require an explicit operator retry.
func (w *bootstrapWorker) Work(ctx context.Context, job *river.Job[BootstrapArgs]) error {
	if err := w.runtime.bootstrap(ctx, job.Args); err != nil {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, saveErr := w.runtime.store.pool.Exec(cleanup, `UPDATE log_service_database_bootstraps SET status='failed',last_error_code='BOOTSTRAP_FAILED',last_error_message='Initialization failed. Verify destination schema, permissions and service logs before retrying' WHERE database_id=$1 AND revision_id=$2`, job.Args.DatabaseID, job.Args.RevisionID)
		if saveErr != nil {
			return saveErr
		}
		w.runtime.logger.Error("bootstrap_failed", "database_id", job.Args.DatabaseID, "error", databaseError("bootstrap", err).Error())
	}
	return nil
}

// schedulerClient safely reads the active queue generation from concurrent management requests.
func (r *Runtime) schedulerClient() *river.Client[pgx.Tx] {
	r.schedulerMu.RLock()
	defer r.schedulerMu.RUnlock()
	return r.scheduler
}

// setScheduler publishes or retires a queue generation without racing operator actions.
func (r *Runtime) setScheduler(client *river.Client[pgx.Tx]) {
	r.schedulerMu.Lock()
	r.scheduler = client
	r.schedulerMu.Unlock()
}

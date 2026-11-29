// Package management exposes narrow service controls independently of HTTP and PostgreSQL.
package management

import (
	"context"
	"time"

	"github.com/jawimanagement/log-services/internal/domain/integration"
	"github.com/jawimanagement/log-services/internal/domain/service"
)

// Control is the durable desired state, separate from the observed process state.
type Control struct {
	Enabled   bool      `json:"enabled"`
	UpdatedAt time.Time `json:"updated_at"`
	UpdatedBy *string   `json:"updated_by"`
}

// Database lists only non-secret destination details from its current revision.
type Database struct {
	ID              string `json:"id"`
	Name            string `json:"name"`
	Enabled         bool   `json:"enabled"`
	DatabaseName    string `json:"database_name"`
	TableCount      int    `json:"table_count"`
	MaxAttempts     int    `json:"max_attempts"`
	BootstrapStatus string `json:"bootstrap_status"`
	BootstrapError  string `json:"bootstrap_error,omitempty"`
}

// Snapshot contains persisted records without database credentials or audit payloads.
type Snapshot struct {
	Control              Control                     `json:"control"`
	Databases            []Database                  `json:"databases"`
	Deliveries           map[string]int64            `json:"deliveries"`
	PeerForwarding       []PeerForwardProgress       `json:"peer_forwarding"`
	PeerForwardingCounts map[string]int64            `json:"peer_forwarding_counts"`
	CloudSubscriptions   []CloudSubscriptionProgress `json:"cloud_subscriptions"`
	CloudPulls           []CloudPullProgress         `json:"cloud_pulls"`
	Snapshots            []SnapshotProgress          `json:"snapshots"`
}

// RetryDefaults describes defaults for future integrations; existing revisions own their policies.
type RetryDefaults struct {
	MaxAttempts      int `json:"max_attempts"`
	InitialDelaySecs int `json:"initial_delay_secs"`
	MaxDelaySecs     int `json:"max_delay_secs"`
}

// Status distinguishes a live management process from an available delivery engine.
type Status struct {
	Snapshot
	WorkerID          string        `json:"worker_id"`
	Version           string        `json:"version"`
	State             service.State `json:"state"`
	StartedAt         time.Time     `json:"started_at"`
	LastHeartbeatAt   time.Time     `json:"last_heartbeat_at"`
	DeliveryAvailable bool          `json:"delivery_available"`
	DeliveryMessage   string        `json:"delivery_message"`
	DefaultRetry      RetryDefaults `json:"default_retry"`
}

// Store picks only the operations needed by the management use cases.
type Store interface {
	Snapshot(context.Context) (Snapshot, error)
	Control(context.Context) (Control, error)
	SetControl(context.Context, bool, string) error
	Heartbeat(context.Context, service.Heartbeat) error
	LastHeartbeat(context.Context, string) (time.Time, error)
}

// Service owns one immutable process identity; operator settings stay in PostgreSQL.
type DeliveryRuntime interface{ Health() (bool, string) }

type Service struct {
	Runtime   DeliveryRuntime
	Store     Store
	WorkerID  string
	Version   string
	StartedAt time.Time
}

// State reports the missing delivery engine explicitly when processing is requested.
func State(enabled bool) service.State {
	if enabled {
		return service.StateDegraded
	}
	return service.StatePaused
}

// Status returns current persisted configuration and the last successful database heartbeat.
func (s *Service) Status(ctx context.Context) (Status, error) {
	snapshot, err := s.Store.Snapshot(ctx)
	if err != nil {
		return Status{}, err
	}
	heartbeat, err := s.Store.LastHeartbeat(ctx, s.WorkerID)
	if err != nil {
		return Status{}, err
	}
	return Status{Snapshot: snapshot, WorkerID: s.WorkerID, Version: s.Version, State: s.observed(snapshot.Control.Enabled), DeliveryAvailable: s.available(), DeliveryMessage: s.issue(), StartedAt: s.StartedAt, LastHeartbeatAt: heartbeat,
		DefaultRetry: RetryDefaults{MaxAttempts: integration.DefaultMaxAttempts, InitialDelaySecs: integration.DefaultInitialDelaySecs, MaxDelaySecs: integration.DefaultMaxDelaySecs}}, nil
}

// SetEnabled persists the operator identity and refreshes the observed heartbeat.
func (s *Service) SetEnabled(ctx context.Context, enabled bool, actor string) (Status, error) {
	if err := s.Store.SetControl(ctx, enabled, actor); err != nil {
		return Status{}, err
	}
	if err := s.Beat(ctx, false); err != nil {
		return Status{}, err
	}
	return s.Status(ctx)
}

// Beat records process liveness or its final stopping state without admitting delivery jobs.
func (s *Service) Beat(ctx context.Context, stopping bool) error {
	control, err := s.Store.Control(ctx)
	if err != nil {
		return err
	}
	state := s.observed(control.Enabled)
	if stopping {
		state = service.StateStopping
	}
	var code, message *string
	if control.Enabled && !stopping && !s.available() {
		c, m := "DELIVERY_UNAVAILABLE", s.issue()
		code, message = &c, &m
	}
	return s.Store.Heartbeat(ctx, service.Heartbeat{WorkerID: s.WorkerID, Version: s.Version, State: state, StartedAt: s.StartedAt, LastHeartbeatAt: time.Now().UTC(), LastErrorCode: code, LastErrorMessage: message})
}

// available reads the live delivery runtime, independently of the persisted pause preference.
func (s *Service) available() bool {
	if s.Runtime == nil {
		return false
	}
	ready, _ := s.Runtime.Health()
	return ready
}

// issue provides a safe reason when the runtime cannot execute delivery.
func (s *Service) issue() string {
	if s.Runtime == nil {
		return "Delivery runtime requires source database and encryption settings"
	}
	_, issue := s.Runtime.Health()
	return issue
}

// observed reports Running only when the requested process can actually synchronize data.
func (s *Service) observed(enabled bool) service.State {
	if !enabled {
		return service.StatePaused
	}
	if s.available() {
		return service.StateRunning
	}
	return service.StateDegraded
}

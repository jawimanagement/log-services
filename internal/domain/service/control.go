// Package service describes persisted operator controls and observed worker health.
package service

import "time"

// Control holds the singleton operator setting and survives service restarts.
// Enabled=false stops new processing and allows active work to finish.
type Control struct {
	Enabled   bool
	UpdatedAt time.Time
	UpdatedBy *string
}

// State reports observed lifecycle state independently of the desired control.
// Installing covers automatic service and River migrations before delivery is ready.
type State string

const (
	StateStarting   State = "starting"
	StateInstalling State = "installing"
	StateRunning    State = "running"
	StatePausing    State = "pausing"
	StatePaused     State = "paused"
	StateDegraded   State = "degraded"
	StateStopping   State = "stopping"
)

// Heartbeat identifies a process and makes stale or stopped workers visible to the UI.
// Queue counts are derived from delivery records rather than persisted here.
type Heartbeat struct {
	WorkerID         string
	State            State
	Version          string
	StartedAt        time.Time
	LastHeartbeatAt  time.Time
	LastErrorCode    *string
	LastErrorMessage *string
}

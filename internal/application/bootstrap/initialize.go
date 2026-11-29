// Package bootstrap prepares durable service state before delivery may start.
package bootstrap

import (
	"context"
	"github.com/jawimanagement/log-services/internal/domain/service"
)

// Report describes schema preparation without exposing connection credentials.
type Report struct {
	Version         int   `json:"version"`
	AppliedVersions []int `json:"applied_versions"`
	Repaired        bool  `json:"repaired"`
	RiverApplied    int   `json:"river_applied"`
	Enabled         bool  `json:"enabled"`
}

// SchemaStore owns migration mechanics and the persisted operator setting.
type SchemaStore interface {
	Prepare(context.Context, func()) (Report, error)
}

// Initialize is the shared startup gate for the CLI and the future delivery process.
func Initialize(ctx context.Context, store SchemaStore, reportState func(service.State)) (Report, error) {
	reportState(service.StateStarting)
	report, err := store.Prepare(ctx, func() { reportState(service.StateInstalling) })
	if err != nil {
		reportState(service.StateDegraded)
		return Report{}, err
	}
	return report, nil
}

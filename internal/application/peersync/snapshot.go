package peersync

import (
	"context"

	domain "github.com/jawimanagement/log-services/internal/domain/peersync"
)

// Snapshots exposes recipient-bound recovery artifacts through the authenticated peer boundary.
type Snapshots interface {
	RequestSnapshot(context.Context, Principal, domain.SnapshotRequest) (domain.SnapshotStatus, error)
	ReadSnapshot(context.Context, Principal, string) (domain.SnapshotStatus, error)
	ReadSnapshotPage(context.Context, Principal, string, int) (domain.SnapshotPage, error)
	ConfirmSnapshot(context.Context, Principal, domain.SnapshotReceipt) (domain.SnapshotReceipt, error)
}

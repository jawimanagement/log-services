package peersync

import (
	"context"
	"errors"

	domain "github.com/jawimanagement/log-services/internal/domain/peersync"
)

// BaselineWork fences one restart-safe request, download, merge or acknowledgment stage.
type BaselineWork struct {
	ID, ClaimID, PullID, PeerNodeID, State string
	Cursor                                 domain.Cursor
	Manifest                               *domain.SnapshotManifest
	NextPage                               int
}

// BaselineLedger owns durable staging and service completion independently of scoring storage and transport.
type BaselineLedger interface {
	ClaimBaseline(context.Context, string) (*BaselineWork, error)
	SaveSnapshotStatus(context.Context, BaselineWork, domain.SnapshotStatus) error
	SaveSnapshotPage(context.Context, BaselineWork, domain.SnapshotPage) error
	SnapshotItems(context.Context, BaselineWork) ([]domain.SnapshotItem, error)
	ProtectBaseline(context.Context, BaselineWork, func() error) error
	MarkBaselineInstalled(context.Context, BaselineWork, domain.SnapshotReceipt) error
	CompleteBaseline(context.Context, BaselineWork, domain.SnapshotReceipt) error
	FailBaseline(context.Context, BaselineWork, DeliveryFailure) error
}

// BaselineRemote reauthorizes each page and final acknowledgment using protected connection settings.
type BaselineRemote interface {
	Request(context.Context, BaselineWork) (domain.SnapshotStatus, error)
	InspectSnapshot(context.Context, BaselineWork) (domain.SnapshotStatus, error)
	SnapshotPage(context.Context, BaselineWork) (domain.SnapshotPage, error)
	ConfirmSnapshot(context.Context, BaselineWork) (domain.SnapshotReceipt, error)
}

// BaselineScoring merges approved ownership partitions and its receipt in one scoring transaction.
type BaselineScoring interface {
	SnapshotReceipt(context.Context, domain.SnapshotManifest) (*domain.SnapshotReceipt, error)
	InstallSnapshot(context.Context, domain.SnapshotManifest, []domain.SnapshotItem) (domain.SnapshotReceipt, error)
}

// Bootstrapper coordinates two durable databases; matching scoring receipts recover an ambiguous service commit.
type Bootstrapper struct {
	Ledger  BaselineLedger
	Remote  BaselineRemote
	Scoring BaselineScoring
	Worker  string
}

// Once executes one bounded stage and leaves the source/target records intact on transfer or integrity failure.
func (b Bootstrapper) Once(ctx context.Context) error {
	work, err := b.Ledger.ClaimBaseline(ctx, b.Worker)
	if err != nil || work == nil {
		return err
	}
	if work.Manifest == nil && (work.State == "downloading" || work.State == "applying" || work.State == "acknowledging") {
		return b.Ledger.FailBaseline(ctx, *work, DeliveryFailure{Code: "SNAPSHOT_MANIFEST_MISSING", Attention: true})
	}
	switch work.State {
	case "requesting", "waiting":
		var status domain.SnapshotStatus
		if work.State == "requesting" {
			status, err = b.Remote.Request(ctx, *work)
		} else {
			status, err = b.Remote.InspectSnapshot(ctx, *work)
		}
		if err == nil {
			err = b.Ledger.SaveSnapshotStatus(ctx, *work, status)
		}
	case "downloading":
		var page domain.SnapshotPage
		page, err = b.Remote.SnapshotPage(ctx, *work)
		if err == nil {
			err = b.Ledger.SaveSnapshotPage(ctx, *work, page)
		}
	case "applying":
		var receipt *domain.SnapshotReceipt
		receipt, err = b.Scoring.SnapshotReceipt(ctx, *work.Manifest)
		if err == nil && receipt == nil {
			var items []domain.SnapshotItem
			items, err = b.Ledger.SnapshotItems(ctx, *work)
			if err == nil {
				err = b.Ledger.ProtectBaseline(ctx, *work, func() error {
					value, applyErr := b.Scoring.InstallSnapshot(ctx, *work.Manifest, items)
					receipt = &value
					return applyErr
				})
			}
		}
		if err == nil {
			err = b.Ledger.MarkBaselineInstalled(ctx, *work, *receipt)
		}
	case "acknowledging":
		var receipt domain.SnapshotReceipt
		receipt, err = b.Remote.ConfirmSnapshot(ctx, *work)
		if err == nil {
			err = b.Ledger.CompleteBaseline(ctx, *work, receipt)
		}
	}
	if err == nil || ctx.Err() != nil {
		return err
	}
	failure := DeliveryFailure{Code: "SNAPSHOT_STORAGE_UNAVAILABLE", Waiting: true}
	var safe *DeliveryFailure
	if errors.As(err, &safe) {
		failure = *safe
	}
	var apply *ApplyFailure
	if errors.As(err, &apply) {
		failure = DeliveryFailure{Code: apply.Code, Attention: apply.State != domain.Waiting, Waiting: apply.State == domain.Waiting}
	}
	return b.Ledger.FailBaseline(ctx, *work, failure)
}

// SnapshotTransport keeps HTTP mechanics out of the snapshot use case.
type SnapshotTransport interface {
	RequestSnapshot(context.Context, Connection, domain.SnapshotRequest) (domain.SnapshotStatus, error)
	ReadSnapshot(context.Context, Connection, string) (domain.SnapshotStatus, error)
	ReadSnapshotPage(context.Context, Connection, string, int) (domain.SnapshotPage, error)
	ConfirmSnapshot(context.Context, Connection, domain.SnapshotReceipt) (domain.SnapshotReceipt, error)
}

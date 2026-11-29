package postgres

import (
	"context"

	app "github.com/jawimanagement/log-services/internal/application/peersync"
	domain "github.com/jawimanagement/log-services/internal/domain/peersync"
)

// BaselineRemote resolves secrets afresh for each bounded stage and never stores plaintext in checkpoints.
type BaselineRemote struct {
	Store     *Store
	Secrets   PeerSecrets
	Transport app.SnapshotTransport
}

// connection pins live peer/credential/grant authorization for one snapshot network request.
func (r BaselineRemote) connection(ctx context.Context, w app.BaselineWork, run func(app.Connection) error) error {
	tx, err := r.Store.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer rollback(tx)
	if err := r.Store.baselineGuard(ctx, tx, w); err != nil {
		return err
	}
	var endpoint, current, credential string
	var ciphertext []byte
	if err := tx.QueryRow(ctx, `SELECT p.endpoint_snapshot,peer.endpoint,c.id,c.secret_ciphertext FROM log_service_peer_pulls p JOIN log_service_peers peer ON peer.node_id=p.peer_node_id JOIN log_service_peer_credentials c ON c.id=p.credential_revision_id AND c.peer_node_id=peer.node_id WHERE p.id=$1`, w.PullID).Scan(&endpoint, &current, &credential, &ciphertext); err != nil {
		return err
	}
	if endpoint != current {
		return &app.DeliveryFailure{Code: "PULL_CONFIGURATION_CHANGED", Attention: true}
	}
	secret, err := r.Secrets.DecryptPeerCredential(ciphertext, credential)
	if err != nil {
		return &app.DeliveryFailure{Code: "CREDENTIAL_UNAVAILABLE", Attention: true}
	}
	if err := run(app.Connection{Endpoint: endpoint, Credential: secret}); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// Request creates an idempotent provider job with the same ID as the durable local installation.
func (r BaselineRemote) Request(ctx context.Context, w app.BaselineWork) (domain.SnapshotStatus, error) {
	var result domain.SnapshotStatus
	err := r.connection(ctx, w, func(c app.Connection) error {
		var err error
		result, err = r.Transport.RequestSnapshot(ctx, c, domain.SnapshotRequest{RequestID: w.ID, Cursor: w.Cursor})
		return err
	})
	return result, err
}

// InspectSnapshot polls build state without holding an HTTP request during export.
func (r BaselineRemote) InspectSnapshot(ctx context.Context, w app.BaselineWork) (domain.SnapshotStatus, error) {
	var result domain.SnapshotStatus
	err := r.connection(ctx, w, func(c app.Connection) error {
		var err error
		result, err = r.Transport.ReadSnapshot(ctx, c, w.ID)
		return err
	})
	return result, err
}

// SnapshotPage retrieves the next missing immutable page after a restart or transient outage.
func (r BaselineRemote) SnapshotPage(ctx context.Context, w app.BaselineWork) (domain.SnapshotPage, error) {
	var result domain.SnapshotPage
	err := r.connection(ctx, w, func(c app.Connection) error {
		var err error
		result, err = r.Transport.ReadSnapshotPage(ctx, c, w.ID, w.NextPage)
		return err
	})
	return result, err
}

// ConfirmSnapshot acknowledges only the exact manifest committed by local scoring storage.
func (r BaselineRemote) ConfirmSnapshot(ctx context.Context, w app.BaselineWork) (domain.SnapshotReceipt, error) {
	var result domain.SnapshotReceipt
	err := r.connection(ctx, w, func(c app.Connection) error {
		var err error
		result, err = r.Transport.ConfirmSnapshot(ctx, c, domain.SnapshotReceipt{SnapshotID: w.ID, Digest: w.Manifest.Digest, Cursor: w.Manifest.Cursor})
		return err
	})
	return result, err
}

var _ app.BaselineRemote = BaselineRemote{}

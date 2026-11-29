package postgres

import (
	"context"
	"errors"

	domain "github.com/jawimanagement/log-services/internal/domain/peersync"
)

// CaptureLocal atomically stores the sealed origin group and its immutable peer route membership.
// It does not schedule network delivery; the peer delivery worker is introduced in Step 6.
func (s *Store) CaptureLocal(ctx context.Context, group domain.Group) error {
	if err := group.Validate(); err != nil {
		return err
	}
	content, err := group.CanonicalBytes()
	if err != nil {
		return err
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer rollback(tx)
	var local bool
	if err := tx.QueryRow(ctx, "SELECT is_local FROM log_service_peer_nodes WHERE id=$1", group.OriginNodeID).Scan(&local); err != nil || !local {
		return errors.New("local peer node must be explicitly configured before capture")
	}
	result, err := tx.Exec(ctx, `INSERT INTO log_service_peer_groups(origin_node_id,group_id,event_id,origin_transaction_id,origin_sequence,protocol_version,payload_version,digest,canonical_content,received_from_node_id) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$1) ON CONFLICT(origin_node_id,group_id) DO NOTHING`, group.OriginNodeID, group.ID, group.EventID, group.OriginTransactionID, group.Sequence, group.ProtocolVersion, group.PayloadVersion, group.Digest, content)
	if err != nil {
		return err
	}
	if result.RowsAffected() == 0 {
		var digest string
		if err := tx.QueryRow(ctx, "SELECT digest FROM log_service_peer_groups WHERE origin_node_id=$1 AND group_id=$2", group.OriginNodeID, group.ID).Scan(&digest); err != nil {
			return err
		}
		if digest != group.Digest {
			return errors.New("local origin identity/content collision")
		}
		return tx.Commit(ctx)
	}
	if _, err := tx.Exec(ctx, "INSERT INTO log_service_peer_applications(origin_node_id,group_id,state,applied_at) VALUES($1,$2,'applied',now())", group.OriginNodeID, group.ID); err != nil {
		return err
	}
	if err := freezePeerRoutes(ctx, tx, group, []string{group.OriginNodeID}, domain.ForwardQueued); err != nil {
		return err
	}
	if err := s.publishCloudGroup(ctx, tx, group.OriginNodeID, group.ID); err != nil {
		return err
	}

	return tx.Commit(ctx)
}

// compile-time contract assertions keep local adapters aligned with application-owned narrow ports.
var _ interface {
	CaptureLocal(context.Context, domain.Group) error
} = (*Store)(nil)

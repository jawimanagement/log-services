package postgres

import (
	"context"

	"github.com/jawimanagement/log-services/internal/application/management"
)

// cloudProgress reads bounded operational views; credentials, endpoints, authorization scopes and event contents stay private.
func (s *Store) cloudProgress(ctx context.Context, snapshot *management.Snapshot) error {
	snapshot.CloudSubscriptions = []management.CloudSubscriptionProgress{}
	snapshot.CloudPulls = []management.CloudPullProgress{}
	rows, err := s.pool.Query(ctx, `SELECT s.id,s.generation,s.peer_node_id,s.enabled,s.revoked_at IS NOT NULL,p.snapshot_required,
 s.next_position-1,s.issued_position,p.received_position,p.applied_position,s.retained_from
 FROM log_service_peer_subscriptions s JOIN log_service_peer_progress p ON p.subscription_id=s.id AND p.generation=s.generation
 ORDER BY (s.revoked_at IS NOT NULL),s.id,s.generation DESC LIMIT 100`)
	if err != nil {
		return err
	}
	for rows.Next() {
		var view management.CloudSubscriptionProgress
		if err := rows.Scan(&view.ID, &view.Generation, &view.PeerNodeID, &view.Enabled, &view.Revoked, &view.SnapshotRequired, &view.PublishedPosition, &view.IssuedPosition, &view.ReceivedPosition, &view.AppliedPosition, &view.RetainedFrom); err != nil {
			rows.Close()
			return err
		}
		snapshot.CloudSubscriptions = append(snapshot.CloudSubscriptions, view)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	rows, err = s.pool.Query(ctx, `SELECT id,peer_node_id,subscription_id,generation,enabled,revoked_at IS NOT NULL,snapshot_required,needs_attention,claim_id IS NOT NULL,
 received_position,applied_position,acknowledged_received,acknowledged_applied,attempt_count,max_attempts,connection_waits,last_poll_at,next_poll_at,error_code
 FROM log_service_peer_pulls ORDER BY (revoked_at IS NOT NULL),created_at DESC,id LIMIT 100`)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var view management.CloudPullProgress
		if err := rows.Scan(&view.ID, &view.PeerNodeID, &view.SubscriptionID, &view.Generation, &view.Enabled, &view.Revoked, &view.SnapshotRequired, &view.NeedsAttention, &view.InProgress, &view.ReceivedPosition, &view.AppliedPosition, &view.AcknowledgedReceived, &view.AcknowledgedApplied, &view.Attempts, &view.MaxAttempts, &view.ConnectionWaits, &view.LastPollAt, &view.NextPollAt, &view.ErrorCode); err != nil {
			return err
		}
		snapshot.CloudPulls = append(snapshot.CloudPulls, view)
	}
	return rows.Err()
}

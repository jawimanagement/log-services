package postgres

import (
	"context"

	"github.com/jawimanagement/log-services/internal/application/management"
)

// peerForwardProgress returns a bounded recent problem/work list plus queue totals, without payloads/endpoints/secrets.
func (s *Store) peerForwardProgress(ctx context.Context, snapshot *management.Snapshot) error {
	snapshot.PeerForwarding = []management.PeerForwardProgress{}
	snapshot.PeerForwardingCounts = map[string]int64{}
	rows, err := s.pool.Query(ctx, "SELECT state,count(*) FROM log_service_peer_forwarding GROUP BY state")
	if err != nil {
		return err
	}
	for rows.Next() {
		var state string
		var count int64
		if err := rows.Scan(&state, &count); err != nil {
			rows.Close()
			return err
		}
		snapshot.PeerForwardingCounts[state] = count
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	rows, err = s.pool.Query(ctx, `SELECT f.id,f.peer_node_id,f.origin_node_id,f.group_id,g.event_id,g.origin_sequence,f.state,
 f.attempt_count,r.max_attempts,f.connection_failures,f.remote_state,f.remote_checked_at,f.delivered_at,
 CASE WHEN f.state='delivered' THEN f.remote_check_at ELSE f.next_attempt_at END,f.last_error_code
 FROM log_service_peer_forwarding f JOIN log_service_peer_groups g USING(origin_node_id,group_id)
 JOIN log_service_peer_routes r ON r.id=f.route_revision_id
 ORDER BY (f.state='delivered' AND f.remote_state='applied'),f.created_at DESC,f.id LIMIT 100`)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var view management.PeerForwardProgress
		if err := rows.Scan(&view.ID, &view.PeerNodeID, &view.OriginNodeID, &view.GroupID, &view.EventID, &view.Sequence, &view.State,
			&view.Attempts, &view.MaxAttempts, &view.ConnectionWaits, &view.RemoteState, &view.RemoteCheckedAt, &view.AcceptedAt, &view.NextAttemptAt, &view.ErrorCode); err != nil {
			return err
		}
		snapshot.PeerForwarding = append(snapshot.PeerForwarding, view)
	}
	return rows.Err()
}

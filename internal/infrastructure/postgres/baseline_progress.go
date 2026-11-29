package postgres

import (
	"context"

	"github.com/jawimanagement/log-services/internal/application/management"
)

// snapshotProgress returns only the newest hundred safe import/export checkpoints for management diagnostics.
func (s *Store) snapshotProgress(ctx context.Context, snapshot *management.Snapshot) error {
	snapshot.Snapshots = []management.SnapshotProgress{}
	rows, err := s.pool.Query(ctx, `WITH exports AS(SELECT * FROM log_service_peer_snapshots ORDER BY created_at DESC,id LIMIT 100),
 imports AS(SELECT * FROM log_service_peer_snapshot_installs ORDER BY created_at DESC,id LIMIT 100)
 SELECT id,direction,peer_node_id,state,pages,total_pages,bytes,attempt_count,max_attempts,in_progress,error_code FROM (
 SELECT j.id,'export' direction,j.peer_node_id,CASE WHEN j.expires_at<=clock_timestamp() THEN 'expired' ELSE j.state END state,(SELECT count(*)::integer FROM log_service_peer_snapshot_pages p WHERE p.snapshot_id=j.id) pages,
 coalesce(jsonb_array_length(j.manifest->'page_digests'),0) total_pages,coalesce((j.manifest->>'byte_count')::bigint,0) bytes,j.attempt_count,j.max_attempts,j.claim_id IS NOT NULL in_progress,j.error_code,j.created_at
 FROM exports j UNION ALL
 SELECT i.id,'import',p.peer_node_id,i.state,i.downloaded_pages,coalesce(jsonb_array_length(i.manifest->'page_digests'),0),i.downloaded_bytes,i.attempt_count,i.max_attempts,i.claim_id IS NOT NULL,i.error_code,i.created_at
 FROM imports i JOIN log_service_peer_pulls p ON p.id=i.pull_id
 ) progress ORDER BY created_at DESC,id LIMIT 100`)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var view management.SnapshotProgress
		if err := rows.Scan(&view.ID, &view.Direction, &view.PeerNodeID, &view.State, &view.Pages, &view.TotalPages, &view.Bytes, &view.Attempts, &view.MaxAttempts, &view.InProgress, &view.ErrorCode); err != nil {
			return err
		}
		snapshot.Snapshots = append(snapshot.Snapshots, view)
	}
	return rows.Err()
}

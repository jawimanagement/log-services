package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
)

// RetainPeerHistory removes bounded payload batches only behind durable application ACKs or explicit offline-support expiry.
// Disabled subscriptions retain support; ownership tombstones and identity/digest ledgers are never pruned.
func (s *Store) RetainPeerHistory(ctx context.Context) error {
	if !s.CloudFeedEnabled || !s.SnapshotsEnabled {
		return nil
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer rollback(tx)
	var days, batch int
	var enabled bool
	err = tx.QueryRow(ctx, `SELECT r.enabled AND c.enabled,r.minimum_age_days,r.batch_size FROM log_service_peer_retention r
 JOIN log_service_control c ON c.singleton WHERE r.singleton AND (r.last_run_at IS NULL OR r.last_run_at<clock_timestamp()-interval '1 minute')
 FOR UPDATE OF r SKIP LOCKED FOR SHARE OF c`).Scan(&enabled, &days, &batch)
	if errors.Is(err, pgx.ErrNoRows) || !enabled {
		return nil
	}
	if err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended(current_database()||current_schema()||':cloud-publication',0))"); err != nil {
		return err
	}
	rows, err := tx.Query(ctx, `SELECT s.id,s.generation,s.retained_from,p.applied_position,s.support_until<clock_timestamp(),s.revoked_at IS NOT NULL,
 coalesce((SELECT max(j.replay_position) FROM log_service_peer_snapshots j WHERE j.subscription_id=s.id AND j.generation=s.generation AND j.scopes=s.scopes AND s.scopes=s.scope_snapshot AND j.state='ready' AND j.expires_at>clock_timestamp()),0),
 coalesce((SELECT min(coalesce(j.replay_position,0)) FROM log_service_peer_snapshots j WHERE j.subscription_id=s.id AND j.generation=s.generation AND j.state IN ('building','ready') AND j.expires_at>clock_timestamp()),s.next_position-1)
 FROM log_service_peer_subscriptions s JOIN log_service_peer_progress p ON p.subscription_id=s.id AND p.generation=s.generation
 ORDER BY s.id,s.generation LIMIT 256 FOR UPDATE OF s,p`)
	if err != nil {
		return err
	}
	type subscription struct {
		id                                           string
		generation, retained, applied, recovery, pin uint64
		expired                                      *bool
		revoked                                      bool
	}
	subs := []subscription{}
	for rows.Next() {
		var sub subscription
		if err := rows.Scan(&sub.id, &sub.generation, &sub.retained, &sub.applied, &sub.expired, &sub.revoked, &sub.recovery, &sub.pin); err != nil {
			rows.Close()
			return err
		}
		subs = append(subs, sub)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	total := 0
	for _, sub := range subs {
		limit := sub.applied
		if sub.revoked {
			limit = sub.pin
		} else if sub.expired != nil && *sub.expired && sub.recovery > 0 {
			limit = max(limit, sub.recovery)
		}
		limit = min(limit, sub.pin)
		if limit < sub.retained || total >= batch {
			continue
		}
		candidates, err := tx.Query(ctx, `SELECT f.position,g.received_at<clock_timestamp()-make_interval(days=>$4) FROM log_service_peer_feed f JOIN log_service_peer_groups g USING(origin_node_id,group_id)
 WHERE f.subscription_id=$1 AND f.generation=$2 AND f.position>=$3 AND f.position<=$5 ORDER BY f.position LIMIT $6`, sub.id, sub.generation, sub.retained, days, limit, batch-total)
		if err != nil {
			return err
		}
		last := sub.retained - 1
		for candidates.Next() {
			var position uint64
			var old bool
			if err := candidates.Scan(&position, &old); err != nil {
				candidates.Close()
				return err
			}
			if !old || position != last+1 {
				break
			}
			last = position
		}
		err = candidates.Err()
		candidates.Close()
		if err != nil {
			return err
		}
		if last < sub.retained {
			continue
		}
		tag, err := tx.Exec(ctx, "DELETE FROM log_service_peer_feed WHERE subscription_id=$1 AND generation=$2 AND position BETWEEN $3 AND $4", sub.id, sub.generation, sub.retained, last)
		if err != nil {
			return err
		}
		total += int(tag.RowsAffected())
		if _, err := tx.Exec(ctx, "UPDATE log_service_peer_subscriptions SET retained_from=$3 WHERE id=$1 AND generation=$2", sub.id, sub.generation, last+1); err != nil {
			return err
		}
		if last > sub.applied {
			if _, err := tx.Exec(ctx, "UPDATE log_service_peer_progress SET snapshot_required=true WHERE subscription_id=$1 AND generation=$2", sub.id, sub.generation); err != nil {
				return err
			}
		}
	}
	// Canonical bytes are released only after every retained feed reference and forwarding/status obligation is gone.
	if _, err := tx.Exec(ctx, `WITH safe AS (
 SELECT g.origin_node_id,g.group_id FROM log_service_peer_groups g JOIN log_service_peer_applications a USING(origin_node_id,group_id)
 WHERE g.canonical_content IS NOT NULL AND g.cloud_published AND a.state='applied' AND g.received_at<clock_timestamp()-make_interval(days=>$1)
 AND NOT EXISTS(SELECT 1 FROM log_service_peer_feed f WHERE f.origin_node_id=g.origin_node_id AND f.group_id=g.group_id)
 AND NOT EXISTS(SELECT 1 FROM log_service_peer_forwarding f WHERE f.origin_node_id=g.origin_node_id AND f.group_id=g.group_id AND (f.state<>'delivered' OR f.remote_state IS DISTINCT FROM 'applied' OR f.claim_id IS NOT NULL))
 ORDER BY g.received_at LIMIT $2 FOR UPDATE OF g SKIP LOCKED
 ) UPDATE log_service_peer_groups g SET canonical_content=NULL,payload_retired_at=clock_timestamp() FROM safe WHERE g.origin_node_id=safe.origin_node_id AND g.group_id=safe.group_id`, days, batch); err != nil {
		return err
	}
	// Expired artifacts cannot be served; retain their small manifests and diagnostic ledgers.
	if _, err := tx.Exec(ctx, `WITH expired AS(SELECT p.snapshot_id,p.page_index FROM log_service_peer_snapshot_pages p JOIN log_service_peer_snapshots j ON j.id=p.snapshot_id WHERE j.expires_at<=clock_timestamp() LIMIT $1)
 DELETE FROM log_service_peer_snapshot_pages p USING expired e WHERE p.snapshot_id=e.snapshot_id AND p.page_index=e.page_index`, batch); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, "UPDATE log_service_peer_retention SET last_run_at=clock_timestamp(),last_pruned_count=$1 WHERE singleton", total); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

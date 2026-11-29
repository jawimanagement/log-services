package postgres

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5"
	domain "github.com/jawimanagement/log-services/internal/domain/peersync"
)

// CloudReady requires explicit cloud capability; the migration never assigns roles or activates a baseline.
func (s *Store) CloudReady(ctx context.Context) error {
	if !s.CloudFeedEnabled {
		return errors.New("cloud feed role is disabled")
	}
	var ready bool
	if err := s.pool.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM log_service_peer_nodes WHERE is_local AND 'cloud'=ANY(capabilities))").Scan(&ready); err != nil {
		return err
	}
	if !ready {
		return errors.New("configure one cloud-capable local node before enabling cloud feeds")
	}
	return nil
}

// ProvisionSubscription installs an immutable complete-event generation for later operator tooling.
// baselineReady is a trusted provisioning assertion, not an HTTP/client-submitted shortcut to Step 8 bootstrap.
func (s *Store) ProvisionSubscription(ctx context.Context, sub domain.Subscription, baselineReady bool) error {
	if _, err := (domain.Cursor{SubscriptionID: sub.ID, Generation: sub.Generation, Position: "0"}).PositionValue(); err != nil {
		return err
	}
	if err := domain.ValidateEventScopes(sub.Scopes); err != nil {
		return err
	}
	if err := s.CloudReady(ctx); err != nil {
		return err
	}
	raw, _ := json.Marshal(sub.Scopes)
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer rollback(tx)
	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended(current_database()||current_schema()||':cloud-publication',0))"); err != nil {
		return err
	}
	var invalid bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM log_service_peer_subscriptions WHERE id=$1 AND
 (generation>=$2 OR revoked_at IS NULL OR peer_node_id<>$3))`, sub.ID, sub.Generation, sub.PeerNodeID).Scan(&invalid); err != nil {
		return err
	}
	if invalid {
		return errors.New("revoke the previous generation and prepare backfill before provisioning its replacement")
	}
	var subscriptions int
	if err := tx.QueryRow(ctx, "SELECT count(*) FROM log_service_peer_subscriptions WHERE revoked_at IS NULL").Scan(&subscriptions); err != nil {
		return err
	}
	if subscriptions >= 256 {
		return errors.New("cloud subscription capacity reached; retire unused generations")
	}
	var peer bool
	if err := tx.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM log_service_peers p JOIN log_service_peer_nodes n ON n.id=p.node_id WHERE p.node_id=$1 AND NOT n.is_local AND 'centralized'=ANY(n.capabilities))", sub.PeerNodeID).Scan(&peer); err != nil || !peer {
		return errors.New("subscription requires a configured centralized peer")
	}
	if _, err := tx.Exec(ctx, `INSERT INTO log_service_peer_subscriptions(id,generation,peer_node_id,scopes,scope_snapshot,enabled) VALUES($1,$2,$3,$4,$4,$5)`, sub.ID, sub.Generation, sub.PeerNodeID, string(raw), sub.Enabled); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, "INSERT INTO log_service_peer_progress(subscription_id,generation,snapshot_required) VALUES($1,$2,$3)", sub.ID, sub.Generation, !baselineReady); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// publishCloudGroup freezes generation membership and commit-safe positions after local application succeeds.
func (s *Store) publishCloudGroup(ctx context.Context, tx pgx.Tx, origin, id string) error {
	if !s.CloudFeedEnabled {
		return nil
	}
	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended(current_database()||current_schema()||':cloud-publication',0))"); err != nil {
		return err
	}
	var event string
	var published, ready bool
	if err := tx.QueryRow(ctx, `SELECT g.event_id,g.cloud_published,a.state='applied' AND NOT EXISTS(
 SELECT 1 FROM log_service_peer_groups earlier WHERE earlier.origin_node_id=g.origin_node_id AND earlier.event_id=g.event_id AND earlier.origin_sequence<g.origin_sequence AND NOT earlier.cloud_published)
 FROM log_service_peer_groups g JOIN log_service_peer_applications a USING(origin_node_id,group_id)
 WHERE g.origin_node_id=$1 AND g.group_id=$2 FOR UPDATE OF g`, origin, id).Scan(&event, &published, &ready); err != nil {
		return err
	}
	if published || !ready {
		return nil
	}
	// Disabled generations retain history while retrieval is paused; revocation ends future membership.
	rows, err := tx.Query(ctx, "SELECT id,generation,scopes,scopes=coalesce(scope_snapshot,'null'::jsonb) FROM log_service_peer_subscriptions WHERE revoked_at IS NULL ORDER BY id,generation LIMIT 257 FOR UPDATE")
	if err != nil {
		return err
	}
	type subscription struct {
		id         string
		generation uint64
		scopes     []domain.Scope
		unchanged  bool
	}
	subs := []subscription{}
	for rows.Next() {
		var sub subscription
		var raw []byte
		if err := rows.Scan(&sub.id, &sub.generation, &raw, &sub.unchanged); err != nil {
			rows.Close()
			return err
		}
		if json.Unmarshal(raw, &sub.scopes) != nil || domain.ValidateEventScopes(sub.scopes) != nil || !sub.unchanged {
			rows.Close()
			return errors.New("cloud subscription scope changed; provision a new generation with baseline/backfill")
		}
		if len(subs) >= 256 {
			rows.Close()
			return errors.New("cloud subscription capacity exceeded")
		}
		subs = append(subs, sub)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	for _, sub := range subs {
		if !domain.AllowsEvent(sub.scopes, event) {
			continue
		}
		var position uint64
		if err := tx.QueryRow(ctx, `UPDATE log_service_peer_subscriptions SET next_position=next_position+1 WHERE id=$1 AND generation=$2 AND next_position<9007199254740991 RETURNING next_position-1`, sub.id, sub.generation).Scan(&position); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, "INSERT INTO log_service_peer_feed(subscription_id,generation,position,origin_node_id,group_id) VALUES($1,$2,$3,$4,$5)", sub.id, sub.generation, position, origin, id); err != nil {
			return err
		}
	}
	_, err = tx.Exec(ctx, "UPDATE log_service_peer_groups SET cloud_published=true WHERE origin_node_id=$1 AND group_id=$2", origin, id)
	return err
}

// PublishCloud repairs application-commit/publication interruptions in bounded original-stream order.
func (s *Store) PublishCloud(ctx context.Context) error {
	if !s.CloudFeedEnabled {
		return nil
	}
	for range 20 {
		tx, err := s.pool.Begin(ctx)
		if err != nil {
			return err
		}
		var origin, id string
		err = tx.QueryRow(ctx, `SELECT g.origin_node_id,g.group_id FROM log_service_peer_groups g JOIN log_service_peer_applications a USING(origin_node_id,group_id)
 WHERE NOT g.cloud_published AND a.state='applied' AND NOT EXISTS(
 SELECT 1 FROM log_service_peer_groups earlier WHERE earlier.origin_node_id=g.origin_node_id AND earlier.event_id=g.event_id AND earlier.origin_sequence<g.origin_sequence AND NOT earlier.cloud_published)
 ORDER BY g.received_at,g.origin_sequence LIMIT 1`).Scan(&origin, &id)
		if errors.Is(err, pgx.ErrNoRows) {
			rollback(tx)
			return nil
		}
		if err == nil {
			err = s.publishCloudGroup(ctx, tx, origin, id)
		}
		if err == nil {
			err = tx.Commit(ctx)
		}
		rollback(tx)
		if err != nil {
			return err
		}
	}
	return nil
}

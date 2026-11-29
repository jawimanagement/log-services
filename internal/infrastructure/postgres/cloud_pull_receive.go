package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"

	"github.com/jackc/pgx/v5"
	app "github.com/jawimanagement/log-services/internal/application/peersync"
	domain "github.com/jawimanagement/log-services/internal/domain/peersync"
)

// ReceivePull atomically stores an entire page, local forwarding obligations, provenance and its reception cursor.
func (s *Store) ReceivePull(ctx context.Context, claim app.PullClaim, page domain.FeedPage) error {
	if err := page.ValidateAfter(claim.Receipt.Received, domain.MaxFeedGroups, domain.MaxFeedBytes); err != nil {
		return &app.DeliveryFailure{Code: "INVALID_FEED_PAGE"}
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer rollback(tx)
	if _, err := tx.Exec(ctx, "SET LOCAL lock_timeout='3s'"); err != nil {
		return err
	}
	var active, unchanged bool
	var received uint64
	var scopesRaw []byte
	var grantID string
	err = tx.QueryRow(ctx, `SELECT p.enabled AND p.revoked_at IS NULL,`+pullConfigMatches+`,p.received_position,p.scopes,p.inbound_grant_revision_id
 FROM log_service_peer_pulls p WHERE p.id=$1 AND p.claim_id=$2 AND p.lease_expires_at>clock_timestamp() FOR UPDATE`, claim.PullID, claim.ID).Scan(&active, &unchanged, &received, &scopesRaw, &grantID)
	if errors.Is(err, pgx.ErrNoRows) {
		return &app.DeliveryFailure{Code: "STALE_PULL_CLAIM", Waiting: true}
	}
	if err != nil {
		return err
	}
	if !active || !unchanged {
		return &app.DeliveryFailure{Code: "PULL_CONFIGURATION_CHANGED", Attention: true}
	}
	start, _ := claim.Receipt.Received.PositionValue()
	if received != start {
		return &app.DeliveryFailure{Code: "STALE_PULL_CURSOR", Attention: true}
	}
	var enabled bool
	if err := tx.QueryRow(ctx, "SELECT enabled FROM log_service_control WHERE singleton FOR SHARE").Scan(&enabled); err != nil {
		return err
	}
	if !enabled {
		return &app.DeliveryFailure{Code: "PROCESSING_PAUSED", Waiting: true}
	}
	var scopes, grantScopes []domain.Scope
	var grantRaw []byte
	var origins []string
	err = tx.QueryRow(ctx, `SELECT permission.scopes,permission.origin_node_ids FROM log_service_peer_inbound_grants permission
 JOIN log_service_peers peer ON peer.node_id=permission.peer_node_id
 WHERE permission.id=$1 AND permission.peer_node_id=$2 AND permission.enabled AND permission.revoked_at IS NULL
 AND peer.enabled AND peer.revoked_at IS NULL FOR SHARE OF permission,peer`, grantID, claim.PeerNodeID).Scan(&grantRaw, &origins)
	if errors.Is(err, pgx.ErrNoRows) {
		return &app.DeliveryFailure{Code: "PULL_AUTHORIZATION_REVOKED", Attention: true}
	}
	if err != nil {
		return err
	}
	if json.Unmarshal(scopesRaw, &scopes) != nil || json.Unmarshal(grantRaw, &grantScopes) != nil || domain.ValidateEventScopes(scopes) != nil || domain.ValidateEventScopes(grantScopes) != nil {
		return &app.DeliveryFailure{Code: "FILTERED_STREAM_UNSUPPORTED", Attention: true}
	}
	if page.SnapshotRequired {
		if _, err := tx.Exec(ctx, "UPDATE log_service_peer_pulls SET snapshot_required=true,error_code='SNAPSHOT_REQUIRED',claim_id=NULL,lease_expires_at=NULL,last_poll_at=clock_timestamp() WHERE id=$1", claim.PullID); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, "UPDATE log_service_peer_pull_attempts SET outcome='needs_attention',finished_at=clock_timestamp(),error_code='SNAPSHOT_REQUIRED' WHERE id=$1 AND outcome='running'", claim.ID); err != nil {
			return err
		}
		return tx.Commit(ctx)
	}
	for index, group := range page.Groups {
		if app.ValidateIncoming(group) != nil || !domain.AllowsEvent(scopes, group.EventID) || !domain.AllowsEvent(grantScopes, group.EventID) || !allowsOrigin(origins, group.OriginNodeID) {
			return &app.DeliveryFailure{Code: "PULL_SCOPE_REJECTED", Attention: true}
		}
		if _, err := acceptPeerGroup(ctx, tx, app.Principal{NodeID: claim.PeerNodeID}, group, claim.PullID); err != nil {
			var safe *app.Failure
			if errors.As(err, &safe) {
				return &app.DeliveryFailure{Code: safe.Code, Attention: true}
			}
			return err
		}
		if _, err := tx.Exec(ctx, "INSERT INTO log_service_peer_pull_groups(pull_id,position,origin_node_id,group_id,digest) VALUES($1,$2,$3,$4,$5)", claim.PullID, start+uint64(index)+1, group.OriginNodeID, group.ID, group.Digest); err != nil {
			return err
		}
	}
	end, _ := page.Next.PositionValue()
	if _, err := tx.Exec(ctx, `UPDATE log_service_peer_pulls SET received_position=$2,claim_id=NULL,lease_expires_at=NULL,attempt_count=0,connection_waits=0,
 next_poll_at=clock_timestamp()+CASE WHEN $3 THEN interval '1 second' ELSE interval '0 seconds' END,last_poll_at=clock_timestamp(),error_code=NULL WHERE id=$1`, claim.PullID, end, len(page.Groups) == 0); err != nil {
		return err
	}
	if err := reconcilePullProgress(ctx, tx, claim.PullID); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, "UPDATE log_service_peer_pull_attempts SET outcome='succeeded',finished_at=clock_timestamp() WHERE id=$1 AND outcome='running'", claim.ID); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// reconcilePullProgress advances only through contiguous positions whose scoring application committed locally.
func reconcilePullProgress(ctx context.Context, tx pgx.Tx, pull string) error {
	_, err := tx.Exec(ctx, `UPDATE log_service_peer_pulls p SET applied_position=coalesce((
 SELECT min(m.position)-1 FROM log_service_peer_pull_groups m JOIN log_service_peer_applications a USING(origin_node_id,group_id)
 WHERE m.pull_id=p.id AND m.position>p.applied_position AND a.state<>'applied'),p.received_position)
 WHERE p.id=$1`, pull)
	return err
}

// reconcileGroupPulls updates application watermarks without coupling them to the subscriber's reception cursor.
func reconcileGroupPulls(ctx context.Context, tx pgx.Tx, origin, id string) error {
	rows, err := tx.Query(ctx, `SELECT p.id FROM log_service_peer_pulls p WHERE EXISTS(
 SELECT 1 FROM log_service_peer_pull_groups m WHERE m.pull_id=p.id AND m.origin_node_id=$1 AND m.group_id=$2)
 ORDER BY p.id FOR UPDATE`, origin, id)
	if err != nil {
		return err
	}
	pulls := []string{}
	for rows.Next() {
		var pull string
		if err := rows.Scan(&pull); err != nil {
			rows.Close()
			return err
		}
		pulls = append(pulls, pull)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	for _, pull := range pulls {
		if err := reconcilePullProgress(ctx, tx, pull); err != nil {
			return err
		}
	}
	return nil
}

// pullReceipt constructs one generation-bound pair without exposing counters as wall-clock values.
func pullReceipt(subscription string, generation, received, applied uint64) domain.FeedReceipt {
	return domain.FeedReceipt{Received: domain.Cursor{SubscriptionID: subscription, Generation: generation, Position: strconv.FormatUint(received, 10)}, Applied: domain.Cursor{SubscriptionID: subscription, Generation: generation, Position: strconv.FormatUint(applied, 10)}}
}

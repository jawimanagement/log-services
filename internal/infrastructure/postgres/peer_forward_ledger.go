package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jawimanagement/log-services/internal/application/integrations"
	app "github.com/jawimanagement/log-services/internal/application/peersync"
	"github.com/jawimanagement/log-services/internal/application/synchronization"
	domain "github.com/jawimanagement/log-services/internal/domain/peersync"
)

// ClaimForward admits one whole group or status check; known earlier unresolved groups fence each destination stream.
func (s *Store) ClaimForward(ctx context.Context, worker string) (*app.ForwardClaim, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer rollback(tx)
	var enabled, locked bool
	if err := tx.QueryRow(ctx, "SELECT enabled FROM log_service_control WHERE singleton FOR SHARE").Scan(&enabled); err != nil || !enabled {
		return nil, err
	}
	// Serialize short claim/recovery transactions across processes, without holding this lock during HTTP.
	if err := tx.QueryRow(ctx, "SELECT pg_try_advisory_xact_lock(hashtextextended(current_database()||current_schema()||':peer-forwarding',0))").Scan(&locked); err != nil || !locked {
		return nil, err
	}
	if err := recoverForwardClaims(ctx, tx); err != nil {
		return nil, err
	}
	var claim app.ForwardClaim
	var raw []byte
	var digest string
	err = tx.QueryRow(ctx, `SELECT f.id,f.route_revision_id,f.peer_node_id,g.canonical_content,g.digest,f.state='delivered'
 FROM log_service_peer_forwarding f JOIN log_service_peer_groups g USING(origin_node_id,group_id)
 JOIN log_service_peer_applications a USING(origin_node_id,group_id)
 JOIN log_service_peer_routes r ON r.id=f.route_revision_id AND r.peer_node_id=f.peer_node_id
 JOIN log_service_peers p ON p.node_id=f.peer_node_id
 JOIN log_service_peer_credentials c ON c.id=r.credential_revision_id AND c.peer_node_id=p.node_id
 WHERE a.state='applied' AND f.claim_id IS NULL AND r.enabled AND r.revoked_at IS NULL
 AND p.enabled AND p.revoked_at IS NULL AND c.revoked_at IS NULL
 AND ((f.state IN ('queued','retry_waiting') AND coalesce(f.next_attempt_at,'-infinity')<=clock_timestamp() AND f.attempt_count<r.max_attempts)
 OR (f.state='delivered' AND f.remote_check_at<=clock_timestamp()))
 AND (f.state='delivered' OR NOT EXISTS(
  SELECT 1 FROM log_service_peer_forwarding earlier JOIN log_service_peer_groups eg USING(origin_node_id,group_id)
  WHERE earlier.peer_node_id=f.peer_node_id AND eg.origin_node_id=g.origin_node_id AND eg.event_id=g.event_id
  AND eg.origin_sequence<g.origin_sequence AND earlier.state<>'delivered'))
 ORDER BY (f.state='delivered'),coalesce(f.next_attempt_at,f.remote_check_at,f.created_at),g.origin_sequence,f.id
 LIMIT 1 FOR UPDATE OF f SKIP LOCKED`).Scan(&claim.ForwardingID, &claim.Route.ID, &claim.Route.PeerNodeID, &raw, &digest, &claim.Poll)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, tx.Commit(ctx)
	}
	if err != nil {
		return nil, err
	}
	if err := json.Unmarshal(raw, &claim.Group); err != nil {
		return nil, err
	}
	claim.Group.Digest = digest
	if err := app.ValidateIncoming(claim.Group); err != nil {
		return nil, err
	}
	claim.ID = integrations.NewID()
	var count, cycle int
	if err := tx.QueryRow(ctx, `UPDATE log_service_peer_forwarding SET claim_id=$2,lease_expires_at=clock_timestamp()+interval '45 seconds',claim_count=claim_count+1,
 state=CASE WHEN state='delivered' THEN state ELSE 'sending' END WHERE id=$1 RETURNING claim_count,retry_cycle`, claim.ForwardingID, claim.ID).Scan(&count, &cycle); err != nil {
		return nil, err
	}
	if _, err := tx.Exec(ctx, `INSERT INTO log_service_peer_attempts(id,forwarding_id,retry_cycle,attempt_number,worker_id,lease_expires_at,is_status_check)
 VALUES($1,$2,$3,$4,$5,clock_timestamp()+interval '45 seconds',$6)`, claim.ID, claim.ForwardingID, cycle, count, worker, claim.Poll); err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return &claim, nil
}

// recoverForwardClaims retries ambiguous requests without losing their identity or spending the processing budget.
func recoverForwardClaims(ctx context.Context, tx pgx.Tx) error {
	if _, err := tx.Exec(ctx, `WITH expired AS (
 SELECT id,claim_id FROM log_service_peer_forwarding WHERE claim_id IS NOT NULL AND lease_expires_at<=clock_timestamp()
 ORDER BY lease_expires_at LIMIT 100 FOR UPDATE SKIP LOCKED
 ), history AS (
 UPDATE log_service_peer_attempts a SET outcome='interrupted',finished_at=clock_timestamp(),error_code='DELIVERY_INTERRUPTED'
 FROM expired e WHERE a.id=e.claim_id AND a.outcome='running'
 ) UPDATE log_service_peer_forwarding f SET claim_id=NULL,lease_expires_at=NULL,
 state=CASE WHEN f.state='delivered' THEN f.state ELSE 'retry_waiting' END,
 next_attempt_at=clock_timestamp()+interval '5 seconds',
 remote_check_at=CASE WHEN f.state='delivered' THEN clock_timestamp()+interval '30 seconds' ELSE f.remote_check_at END,
 last_error_code='DELIVERY_INTERRUPTED' FROM expired e WHERE f.id=e.id`); err != nil {
		return err
	}
	// Revocation is explicit cancellation, never a fabricated durable acceptance or processed=true.
	_, err := tx.Exec(ctx, `WITH revoked AS (
 SELECT f.id FROM log_service_peer_forwarding f JOIN log_service_peer_routes r ON r.id=f.route_revision_id
 JOIN log_service_peers p ON p.node_id=f.peer_node_id
 JOIN log_service_peer_credentials c ON c.id=r.credential_revision_id
 WHERE f.state NOT IN ('delivered','revoked') AND f.claim_id IS NULL
 AND (r.revoked_at IS NOT NULL OR p.revoked_at IS NOT NULL OR c.revoked_at IS NOT NULL)
 ORDER BY f.created_at LIMIT 100 FOR UPDATE OF f SKIP LOCKED
 ) UPDATE log_service_peer_forwarding f SET state='revoked',last_error_code='ROUTE_REVOKED' FROM revoked r WHERE f.id=r.id`)
	return err
}

// FinishForward commits a matching receipt separately from remote application; old claims cannot overwrite new work.
func (s *Store) FinishForward(ctx context.Context, claim app.ForwardClaim, ack domain.Acknowledgment) error {
	if err := ack.ValidateFor(claim.Group); err != nil {
		return err
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer rollback(tx)
	result, err := tx.Exec(ctx, `UPDATE log_service_peer_forwarding SET state='delivered',delivered_at=coalesce(delivered_at,clock_timestamp()),
 remote_state=$3,remote_checked_at=clock_timestamp(),
 remote_check_at=CASE WHEN $3 IN ('applied','conflict','needs_attention') THEN NULL ELSE clock_timestamp()+interval '30 seconds' END,
 claim_id=NULL,lease_expires_at=NULL,last_error_code=NULL,connection_failures=0,
 attempt_count=attempt_count+CASE WHEN $4 THEN 0 ELSE 1 END
 WHERE id=$1 AND claim_id=$2 AND state IN ('sending','delivered') AND origin_node_id=$5 AND group_id=$6
 AND EXISTS(SELECT 1 FROM log_service_peer_groups g WHERE g.origin_node_id=$5 AND g.group_id=$6 AND g.digest=$7)`, claim.ForwardingID, claim.ID, ack.State, claim.Poll, ack.OriginNodeID, ack.GroupID, ack.Digest)
	if err != nil {
		return err
	}
	if result.RowsAffected() == 0 {
		return tx.Commit(ctx)
	}
	outcome := "accepted"
	if claim.Poll {
		outcome = "status_checked"
	}
	if _, err := tx.Exec(ctx, "UPDATE log_service_peer_attempts SET outcome=$2,finished_at=clock_timestamp() WHERE id=$1 AND outcome='running'", claim.ID, outcome); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// FailForward uses capped connection backoff separately from the immutable route's processing-attempt policy.
func (s *Store) FailForward(ctx context.Context, claim app.ForwardClaim, failure app.DeliveryFailure) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer rollback(tx)
	var attempts, connections, maximum int
	err = tx.QueryRow(ctx, `SELECT f.attempt_count,f.connection_failures,r.max_attempts FROM log_service_peer_forwarding f
 JOIN log_service_peer_routes r ON r.id=f.route_revision_id WHERE f.id=$1 AND f.claim_id=$2 AND f.lease_expires_at>clock_timestamp()
 FOR UPDATE OF f`, claim.ForwardingID, claim.ID).Scan(&attempts, &connections, &maximum)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	outcome := "transient_error"
	state := domain.ForwardRetry
	if failure.Waiting {
		connections++
		outcome = "waiting"
	} else if !claim.Poll {
		attempts++
	}
	delay := synchronization.RetryDelay(max(connections, attempts), 5, 300)
	delay = min(300*time.Second, max(delay, failure.RetryAfter))
	if claim.Poll {
		delay = max(30*time.Second, delay)
	}
	if failure.Attention || (!claim.Poll && attempts >= maximum) {
		state, outcome = domain.ForwardAttention, "permanent_error"
	}
	if failure.Revoked {
		state, outcome = domain.ForwardRevoked, "revoked"
	}
	if claim.Poll {
		state = domain.ForwardDelivered // Status failures cannot erase a proven remote acceptance.
	}
	var pollAt *time.Time
	if claim.Poll && !failure.Attention && !failure.Revoked {
		next := time.Now().UTC().Add(delay)
		pollAt = &next
	}
	if _, err := tx.Exec(ctx, `UPDATE log_service_peer_forwarding SET state=$3,attempt_count=$4,connection_failures=$5,
 next_attempt_at=clock_timestamp()+$6::interval,remote_check_at=$7,last_error_code=$8,claim_id=NULL,lease_expires_at=NULL
 WHERE id=$1 AND claim_id=$2`, claim.ForwardingID, claim.ID, state, attempts, connections, delay.String(), pollAt, failure.Code); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, "UPDATE log_service_peer_attempts SET outcome=$2,finished_at=clock_timestamp(),error_code=$3 WHERE id=$1 AND outcome='running'", claim.ID, outcome, failure.Code); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

var _ app.ForwardLedger = (*Store)(nil)

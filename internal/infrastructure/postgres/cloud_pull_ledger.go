package postgres

import (
	"context"
	"errors"
	"math/rand/v2"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jawimanagement/log-services/internal/application/integrations"
	app "github.com/jawimanagement/log-services/internal/application/peersync"
	"github.com/jawimanagement/log-services/internal/application/synchronization"
	domain "github.com/jawimanagement/log-services/internal/domain/peersync"
)

// PullReady checks capability without equating cloud connectivity with local process liveness.
func (s *Store) PullReady(ctx context.Context) error {
	var ready bool
	if err := s.pool.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM log_service_peer_nodes WHERE is_local AND 'centralized'=ANY(capabilities))").Scan(&ready); err != nil {
		return err
	}
	if !ready {
		return errors.New("cloud retrieval requires a configured centralized local node")
	}
	return nil
}

// ClaimPull leases a page read or pending durable receipt, never spending processing attempts for an offline cloud.
func (s *Store) ClaimPull(ctx context.Context, worker string) (*app.PullClaim, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer rollback(tx)
	var enabled, locked bool
	if err := tx.QueryRow(ctx, "SELECT enabled FROM log_service_control WHERE singleton FOR SHARE").Scan(&enabled); err != nil || !enabled {
		return nil, err
	}
	if err := tx.QueryRow(ctx, "SELECT pg_try_advisory_xact_lock(hashtextextended(current_database()||current_schema()||':cloud-pull',0))").Scan(&locked); err != nil || !locked {
		return nil, err
	}
	if _, err := tx.Exec(ctx, `WITH expired AS (
 SELECT id,claim_id FROM log_service_peer_pulls WHERE claim_id IS NOT NULL AND lease_expires_at<=clock_timestamp()
 ORDER BY lease_expires_at LIMIT 100 FOR UPDATE SKIP LOCKED
 ), history AS (
 UPDATE log_service_peer_pull_attempts a SET outcome='interrupted',finished_at=clock_timestamp(),error_code='PULL_INTERRUPTED'
 FROM expired e WHERE a.id=e.claim_id AND a.outcome='running'
 ) UPDATE log_service_peer_pulls p SET claim_id=NULL,lease_expires_at=NULL,error_code='PULL_INTERRUPTED',next_poll_at=clock_timestamp()+interval '5 seconds' FROM expired e WHERE p.id=e.id`); err != nil {
		return nil, err
	}
	var claim app.PullClaim
	var subscription string
	var generation, received, applied uint64
	err = tx.QueryRow(ctx, `SELECT id,peer_node_id,subscription_id,generation,received_position,applied_position,
 received_position>acknowledged_received OR applied_position>acknowledged_applied FROM log_service_peer_pulls
 WHERE enabled AND revoked_at IS NULL AND NOT snapshot_required AND NOT needs_attention AND claim_id IS NULL
 AND attempt_count<max_attempts AND next_poll_at<=clock_timestamp()
 ORDER BY next_poll_at,last_poll_at NULLS FIRST,id LIMIT 1 FOR UPDATE SKIP LOCKED`).Scan(&claim.PullID, &claim.PeerNodeID, &subscription, &generation, &received, &applied, &claim.Acknowledge)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, tx.Commit(ctx)
	}
	if err != nil {
		return nil, err
	}
	claim.ID = integrations.NewID()
	claim.Receipt = pullReceipt(subscription, generation, received, applied)
	var number int
	if err := tx.QueryRow(ctx, "UPDATE log_service_peer_pulls SET claim_id=$2,lease_expires_at=clock_timestamp()+interval '45 seconds',claim_count=claim_count+1 WHERE id=$1 RETURNING claim_count", claim.PullID, claim.ID).Scan(&number); err != nil {
		return nil, err
	}
	kind := "read"
	if claim.Acknowledge {
		kind = "acknowledge"
	}
	if _, err := tx.Exec(ctx, "INSERT INTO log_service_peer_pull_attempts(id,pull_id,claim_number,worker_id,kind,lease_expires_at) VALUES($1,$2,$3,$4,$5,clock_timestamp()+interval '45 seconds')", claim.ID, claim.PullID, number, worker, kind); err != nil {
		return nil, err
	}
	return &claim, tx.Commit(ctx)
}

// CompletePullReceipt marks only the cursor pair that the cloud durably acknowledged for this current claim.
func (s *Store) CompletePullReceipt(ctx context.Context, claim app.PullClaim, receipt domain.FeedReceipt) error {
	if receipt.Validate() != nil || receipt != claim.Receipt {
		return &app.DeliveryFailure{Code: "INVALID_FEED_RECEIPT"}
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer rollback(tx)
	received, _ := receipt.Received.PositionValue()
	applied, _ := receipt.Applied.PositionValue()
	result, err := tx.Exec(ctx, `UPDATE log_service_peer_pulls SET acknowledged_received=greatest(acknowledged_received,$3),
 acknowledged_applied=greatest(acknowledged_applied,$4),claim_id=NULL,lease_expires_at=NULL,attempt_count=0,connection_waits=0,
 next_poll_at=clock_timestamp(),last_poll_at=clock_timestamp(),error_code=NULL WHERE id=$1 AND claim_id=$2 AND enabled AND revoked_at IS NULL
 AND subscription_id=$5 AND generation=$6 AND `+`config_snapshot=jsonb_build_object('peer',peer_node_id,'credential',credential_revision_id,'grant',inbound_grant_revision_id,'endpoint',endpoint_snapshot,'subscription',subscription_id,'generation',generation,'scopes',scopes)`, claim.PullID, claim.ID, received, applied, receipt.Received.SubscriptionID, receipt.Received.Generation)
	if err != nil {
		return err
	}
	if result.RowsAffected() == 0 {
		return &app.DeliveryFailure{Code: "STALE_PULL_CLAIM", Waiting: true}
	}
	if _, err := tx.Exec(ctx, "UPDATE log_service_peer_pull_attempts SET outcome='succeeded',finished_at=clock_timestamp() WHERE id=$1 AND outcome='running'", claim.ID); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// FailPull keeps outages/backpressure outside the three-attempt protocol budget and preserves all durable cursors.
func (s *Store) FailPull(ctx context.Context, claim app.PullClaim, failure app.DeliveryFailure) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer rollback(tx)
	var attempts, waits, maximum int
	err = tx.QueryRow(ctx, "SELECT attempt_count,connection_waits,max_attempts FROM log_service_peer_pulls WHERE id=$1 AND claim_id=$2 AND lease_expires_at>clock_timestamp() FOR UPDATE", claim.PullID, claim.ID).Scan(&attempts, &waits, &maximum)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	outcome := "protocol_error"
	if failure.Waiting {
		waits++
		outcome = "waiting"
	} else {
		attempts++
	}
	attention := failure.Attention || failure.Revoked || attempts >= maximum
	if attention {
		outcome = "needs_attention"
	}
	delay := min(300*time.Second, max(synchronization.RetryDelay(max(attempts, waits), 5, 300), failure.RetryAfter))
	if failure.Waiting && delay < 300*time.Second {
		delay = min(300*time.Second, delay+time.Duration(rand.Int64N(int64(delay/5)+1)))
	}
	if _, err := tx.Exec(ctx, `UPDATE log_service_peer_pulls SET attempt_count=$3,connection_waits=$4,needs_attention=$5,next_poll_at=clock_timestamp()+$6::interval,
 snapshot_required=snapshot_required OR $8,
 error_code=$7,claim_id=NULL,lease_expires_at=NULL,last_poll_at=clock_timestamp() WHERE id=$1 AND claim_id=$2`, claim.PullID, claim.ID, attempts, waits, attention, delay.String(), failure.Code, failure.Code == "SNAPSHOT_REQUIRED"); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, "UPDATE log_service_peer_pull_attempts SET outcome=$2,finished_at=clock_timestamp(),error_code=$3 WHERE id=$1 AND outcome='running'", claim.ID, outcome, failure.Code); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

var _ app.PullLedger = (*Store)(nil)

package postgres

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jawimanagement/log-services/internal/application/integrations"
	app "github.com/jawimanagement/log-services/internal/application/peersync"
	"github.com/jawimanagement/log-services/internal/application/synchronization"
	domain "github.com/jawimanagement/log-services/internal/domain/peersync"
)

// verifyApplicationIdentity prevents accidentally applying one installation's inbox to another scoring source.
func (s *Store) verifyApplicationIdentity(ctx context.Context, expectedNodeID string) error {
	var id string
	if err := s.pool.QueryRow(ctx, "SELECT id FROM log_service_peer_nodes WHERE is_local").Scan(&id); err != nil {
		return err
	}
	if expectedNodeID == "" || id != expectedNodeID {
		return errors.New("service and scoring application identities differ")
	}
	return nil
}

// PeerApplicationStreamsReady prevents filtered origin sequences from being mistaken for missing messages.
// Scoped delivery requires an explicit filtered-stream ordering contract in the sending/catch-up phases.
func (s *Store) PeerApplicationStreamsReady(ctx context.Context) error {
	rows, err := s.pool.Query(ctx, `SELECT scopes FROM log_service_peer_inbound_grants WHERE enabled AND revoked_at IS NULL UNION ALL SELECT scopes FROM log_service_peer_routes WHERE enabled AND revoked_at IS NULL`)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var raw []byte
		if err := rows.Scan(&raw); err != nil {
			return err
		}
		var scopes []domain.Scope
		if err := json.Unmarshal(raw, &scopes); err != nil {
			return err
		}
		for _, scope := range scopes {
			if err := scope.Validate(); err != nil {
				return err
			}
			if !scope.AllArenas {
				return errors.New("peer application requires event-wide routes until filtered stream ordering is implemented")
			}
		}
	}
	return rows.Err()
}

// RecoveryCandidates identifies ambiguous executions without retaining source payloads in memory.
func (s *Store) RecoveryCandidates(ctx context.Context) ([]domain.ApplicationReceipt, error) {
	rows, err := s.pool.Query(ctx, `WITH candidates AS (
 SELECT origin_node_id,group_id FROM log_service_peer_applications WHERE state='applying' OR (state<>'applied' AND error_code IN ('INTERRUPTED','TEMPORARY_STORAGE_ERROR')) ORDER BY last_reconciled_at LIMIT 20 FOR UPDATE SKIP LOCKED
 ), marked AS (
 UPDATE log_service_peer_applications a SET last_reconciled_at=clock_timestamp() FROM candidates c WHERE a.origin_node_id=c.origin_node_id AND a.group_id=c.group_id RETURNING a.origin_node_id,a.group_id
 ) SELECT g.origin_node_id,g.group_id,g.digest FROM marked JOIN log_service_peer_groups g USING(origin_node_id,group_id)`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := []domain.ApplicationReceipt{}
	for rows.Next() {
		var r domain.ApplicationReceipt
		if err := rows.Scan(&r.OriginNodeID, &r.GroupID, &r.Digest); err != nil {
			return nil, err
		}
		result = append(result, r)
	}
	return result, rows.Err()
}

// ClaimApplication fences a bounded execution and never lets a known unresolved earlier origin group be overtaken.
func (s *Store) ClaimApplication(ctx context.Context) (*app.Claim, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer rollback(tx)
	var enabled bool
	if err := tx.QueryRow(ctx, "SELECT enabled FROM log_service_control WHERE singleton FOR SHARE").Scan(&enabled); err != nil {
		return nil, err
	}
	if !enabled {
		return nil, nil
	}
	// Snapshot admission shares this short lock; existing claims drain before the final merge.
	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended(current_database()||current_schema()||':baseline-admission',0))"); err != nil {
		return nil, err
	}
	// Expired leases retain their history and spend one interrupted execution; receipt recovery ran first.
	if _, err := tx.Exec(ctx, `UPDATE log_service_peer_application_attempts p SET outcome='interrupted',finished_at=clock_timestamp(),error_code='INTERRUPTED' FROM log_service_peer_applications a WHERE a.state='applying' AND a.lease_expires_at<=clock_timestamp() AND p.id=a.claim_id AND p.outcome='running'`); err != nil {
		return nil, err
	}
	if _, err := tx.Exec(ctx, `UPDATE log_service_peer_applications SET state=CASE WHEN attempt_count+1>=max_attempts THEN 'needs_attention' ELSE 'received' END,attempt_count=attempt_count+1,claim_id=NULL,lease_expires_at=NULL,error_code='INTERRUPTED',next_attempt_at=clock_timestamp()+interval '5 seconds' WHERE state='applying' AND lease_expires_at<=clock_timestamp()`); err != nil {
		return nil, err
	}
	var raw []byte
	var digest string
	var claim app.Claim
	var number int
	err = tx.QueryRow(ctx, `SELECT g.canonical_content,g.digest FROM log_service_peer_applications a JOIN log_service_peer_groups g USING(origin_node_id,group_id) WHERE a.state IN ('received','waiting_predecessor') AND a.next_attempt_at<=clock_timestamp() AND a.attempt_count<a.max_attempts
 AND NOT EXISTS(SELECT 1 FROM log_service_peer_groups earlier JOIN log_service_peer_applications pending USING(origin_node_id,group_id) WHERE earlier.origin_node_id=g.origin_node_id AND earlier.event_id=g.event_id AND earlier.origin_sequence<g.origin_sequence AND pending.state<>'applied')
 AND NOT EXISTS(SELECT 1 FROM log_service_peer_snapshot_installs i WHERE i.state<>'complete' AND EXISTS(SELECT 1 FROM jsonb_array_elements(i.scopes) scope WHERE scope->>'event_id'=g.event_id))
 ORDER BY g.received_at,g.origin_sequence LIMIT 1 FOR UPDATE OF a SKIP LOCKED`).Scan(&raw, &digest)
	if errors.Is(err, pgx.ErrNoRows) {
		if err := tx.Commit(ctx); err != nil {
			return nil, err
		}
		return nil, nil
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
	if err := tx.QueryRow(ctx, `UPDATE log_service_peer_applications SET state='applying',claim_id=$1,lease_expires_at=clock_timestamp()+interval '45 seconds',claim_count=claim_count+1 WHERE origin_node_id=$2 AND group_id=$3 RETURNING claim_count`, claim.ID, claim.Group.OriginNodeID, claim.Group.ID).Scan(&number); err != nil {
		return nil, err
	}
	if _, err := tx.Exec(ctx, `INSERT INTO log_service_peer_application_attempts(id,origin_node_id,group_id,claim_number,lease_expires_at) SELECT $1,origin_node_id,group_id,$2,lease_expires_at FROM log_service_peer_applications WHERE origin_node_id=$3 AND group_id=$4`, claim.ID, number, claim.Group.OriginNodeID, claim.Group.ID); err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return &claim, nil
}

// FailApplication fences stale workers and separates dependency waits from the three-execution failure budget.
func (s *Store) FailApplication(ctx context.Context, claim app.Claim, failure app.ApplyFailure) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer rollback(tx)
	var count, maximum, claims int
	err = tx.QueryRow(ctx, `SELECT attempt_count,max_attempts,claim_count FROM log_service_peer_applications WHERE origin_node_id=$1 AND group_id=$2 AND state='applying' AND claim_id=$3 AND lease_expires_at>clock_timestamp() FOR UPDATE`, claim.Group.OriginNodeID, claim.Group.ID, claim.ID).Scan(&count, &maximum, &claims)
	if errors.Is(err, pgx.ErrNoRows) {
		return errors.New("peer application lease lost")
	}
	if err != nil {
		return err
	}
	state := failure.State
	outcome := "transient_error"
	if state == domain.Waiting {
		outcome = "waiting"
	} else {
		count++
		if state == domain.Conflict {
			outcome = "conflict"
		} else if state == domain.NeedsAttention {
			outcome = "permanent_error"
		}
		if state == domain.Received && count >= maximum {
			state = domain.NeedsAttention
		}
	}
	delay := synchronization.RetryDelay(max(count, claims), 5, 300)
	if _, err := tx.Exec(ctx, `UPDATE log_service_peer_application_attempts SET outcome=$1,finished_at=clock_timestamp(),error_code=$2 WHERE id=$3 AND outcome='running'`, outcome, failure.Code, claim.ID); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `UPDATE log_service_peer_applications SET state=$1,attempt_count=$2,claim_id=NULL,lease_expires_at=NULL,error_code=$3,next_attempt_at=clock_timestamp()+($4::double precision*interval '1 second') WHERE origin_node_id=$5 AND group_id=$6`, state, count, failure.Code, delay.Seconds(), claim.Group.OriginNodeID, claim.Group.ID); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// Complete records verified scoring truth and releases blocked forwarding in the same service transaction.
// A committed immutable receipt remains authoritative even after a lease expired or a response was lost.
func (s *Store) Complete(ctx context.Context, r domain.ApplicationReceipt) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer rollback(tx)
	var digest string
	var state domain.ApplicationState
	var claim *string
	if err := tx.QueryRow(ctx, `SELECT g.digest,a.state,a.claim_id FROM log_service_peer_groups g JOIN log_service_peer_applications a USING(origin_node_id,group_id) WHERE g.origin_node_id=$1 AND g.group_id=$2 FOR UPDATE OF a`, r.OriginNodeID, r.GroupID).Scan(&digest, &state, &claim); err != nil {
		return err
	}
	if digest != r.Digest || r.AppliedAt.IsZero() {
		return errors.New("scoring receipt does not match accepted group")
	}
	if state == domain.Applied {
		if err := s.publishCloudGroup(ctx, tx, r.OriginNodeID, r.GroupID); err != nil {
			return err
		}
		if err := reconcileGroupPulls(ctx, tx, r.OriginNodeID, r.GroupID); err != nil {
			return err
		}
		return tx.Commit(ctx)
	}
	if claim != nil {
		if _, err := tx.Exec(ctx, `UPDATE log_service_peer_application_attempts SET outcome='succeeded',finished_at=clock_timestamp(),error_code=NULL WHERE id=$1 AND outcome='running'`, *claim); err != nil {
			return err
		}
	}
	if _, err := tx.Exec(ctx, `UPDATE log_service_peer_applications SET state='applied',applied_at=$1,attempt_count=attempt_count+CASE WHEN claim_id IS NULL THEN 0 ELSE 1 END,claim_id=NULL,lease_expires_at=NULL,error_code=NULL WHERE origin_node_id=$2 AND group_id=$3`, r.AppliedAt, r.OriginNodeID, r.GroupID); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `UPDATE log_service_peer_forwarding SET state='queued' WHERE origin_node_id=$1 AND group_id=$2 AND state='blocked_application'`, r.OriginNodeID, r.GroupID); err != nil {
		return err
	}
	if err := s.publishCloudGroup(ctx, tx, r.OriginNodeID, r.GroupID); err != nil {
		return err
	}
	if err := reconcileGroupPulls(ctx, tx, r.OriginNodeID, r.GroupID); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	app "github.com/jawimanagement/log-services/internal/application/peerconfig"
)

// ListIncoming returns 50 unresolved groups in stable acceptance order, with one lookahead for pagination.
func (s *Store) ListIncoming(ctx context.Context, after app.ApplicationRef) (app.ApplicationPage, error) {
	result := app.ApplicationPage{Items: []app.IncomingApplication{}}
	var at time.Time
	if after != (app.ApplicationRef{}) {
		err := s.pool.QueryRow(ctx, `SELECT received_at FROM log_service_peer_groups WHERE origin_node_id=$1 AND group_id=$2`, after.OriginNodeID, after.GroupID).Scan(&at)
		if errors.Is(err, pgx.ErrNoRows) {
			return result, &app.Error{Status: 404, Code: "APPLICATION_NOT_FOUND", Message: "The incoming page cursor does not exist; reload the first page"}
		}
		if err != nil {
			return result, err
		}
	}
	rows, err := s.pool.Query(ctx, `SELECT g.origin_node_id,g.group_id,g.event_id,g.origin_sequence,a.state,a.attempt_count,a.max_attempts,a.claim_count,g.received_at,a.next_attempt_at,a.error_code
 FROM log_service_peer_applications a JOIN log_service_peer_groups g USING(origin_node_id,group_id)
 WHERE a.state<>'applied' AND ($1::text='' OR (g.received_at,g.origin_node_id,g.group_id)>($2::timestamptz,$1::text,$3::text))
 ORDER BY g.received_at,g.origin_node_id,g.group_id LIMIT 51`, after.OriginNodeID, at, after.GroupID)
	if err != nil {
		return result, err
	}
	defer rows.Close()
	for rows.Next() {
		var item app.IncomingApplication
		if err := rows.Scan(&item.OriginNodeID, &item.GroupID, &item.EventID, &item.Sequence, &item.State, &item.Attempts, &item.MaxAttempts, &item.ClaimCount, &item.ReceivedAt, &item.NextAttemptAt, &item.ErrorCode); err != nil {
			return result, err
		}
		if len(result.Items) == 50 {
			last := result.Items[49].ApplicationRef
			result.Next = &last
			break
		}
		result.Items = append(result.Items, item)
	}
	return result, rows.Err()
}

// ListApplicationAttempts preserves every claim across retry cycles and reads only 25 safe diagnostic entries.
func (s *Store) ListApplicationAttempts(ctx context.Context, ref app.ApplicationRef, before int) (app.AttemptPage, error) {
	result := app.AttemptPage{Items: []app.ApplicationAttempt{}}
	var exists bool
	if err := s.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM log_service_peer_applications WHERE origin_node_id=$1 AND group_id=$2)`, ref.OriginNodeID, ref.GroupID).Scan(&exists); err != nil {
		return result, err
	}
	if !exists {
		return result, &app.Error{Status: 404, Code: "APPLICATION_NOT_FOUND", Message: "Incoming update not found"}
	}
	rows, err := s.pool.Query(ctx, `SELECT claim_number,outcome,started_at,finished_at,error_code FROM log_service_peer_application_attempts
 WHERE origin_node_id=$1 AND group_id=$2 AND ($3::integer=0 OR claim_number<$3) ORDER BY claim_number DESC LIMIT 26`, ref.OriginNodeID, ref.GroupID, before)
	if err != nil {
		return result, err
	}
	defer rows.Close()
	for rows.Next() {
		var item app.ApplicationAttempt
		if err := rows.Scan(&item.ClaimNumber, &item.Outcome, &item.StartedAt, &item.FinishedAt, &item.ErrorCode); err != nil {
			return result, err
		}
		if len(result.Items) == 25 {
			last := result.Items[24].ClaimNumber
			result.NextBefore = &last
			break
		}
		result.Items = append(result.Items, item)
	}
	return result, rows.Err()
}

// RetryIncoming atomically starts a new three-attempt budget without changing claims, content, receipts or sequence.
func (s *Store) RetryIncoming(ctx context.Context, ref app.ApplicationRef, actor string) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer rollback(tx)
	tag, err := tx.Exec(ctx, `UPDATE log_service_peer_applications a SET state='received',attempt_count=0,next_attempt_at=clock_timestamp(),error_code=NULL
 WHERE origin_node_id=$1 AND group_id=$2 AND state IN ('conflict','needs_attention') AND claim_id IS NULL
 AND NOT EXISTS(SELECT 1 FROM log_service_peer_application_attempts h WHERE h.origin_node_id=a.origin_node_id AND h.group_id=a.group_id AND h.outcome='running')`, ref.OriginNodeID, ref.GroupID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return &app.Error{Status: 409, Code: "RETRY_NOT_AVAILABLE", Message: "Only failed, unclaimed incoming updates can be retried; reload their current state"}
	}
	if err := auditPeerConfig(ctx, tx, actor, "peer_application_retry", ref.OriginNodeID+":"+ref.GroupID); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

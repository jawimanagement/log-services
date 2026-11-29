package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"

	"github.com/jackc/pgx/v5"
	"github.com/jawimanagement/log-services/internal/application/integrations"
	app "github.com/jawimanagement/log-services/internal/application/peersync"
	domain "github.com/jawimanagement/log-services/internal/domain/peersync"
)

// snapshotBuild carries one fenced provider job; incomplete MVCC exports are rebuilt after interruption.
type snapshotBuild struct {
	ID, ClaimID, SourceNodeID, PeerNodeID string
	Cursor                                domain.Cursor
	Scopes                                []domain.Scope
}

// snapshotAccess enforces the opt-in role and global pause before authorizing a live subscription.
func (s *Store) snapshotAccess(ctx context.Context, tx pgx.Tx, actor app.Principal, cursor domain.Cursor) (authorizedSubscription, error) {
	if !s.SnapshotsEnabled {
		return authorizedSubscription{}, &app.Failure{Code: "FORBIDDEN"}
	}
	var enabled bool
	if err := tx.QueryRow(ctx, "SELECT enabled FROM log_service_control WHERE singleton FOR SHARE").Scan(&enabled); err != nil {
		return authorizedSubscription{}, err
	}
	if !enabled {
		return authorizedSubscription{}, &app.Failure{Code: "RECEIVER_PAUSED"}
	}
	return s.authorizeSubscription(ctx, tx, actor, cursor)
}

// RequestSnapshot queues an idempotent build without keeping a request open during the source export.
func (s *Store) RequestSnapshot(ctx context.Context, actor app.Principal, request domain.SnapshotRequest) (domain.SnapshotStatus, error) {
	result := domain.SnapshotStatus{ID: request.RequestID}
	if _, err := (domain.Cursor{SubscriptionID: request.RequestID, Generation: 1, Position: "0"}).PositionValue(); err != nil {
		return result, &app.Failure{Code: "INVALID_REQUEST"}
	}
	if _, err := request.Cursor.PositionValue(); err != nil {
		return result, &app.Failure{Code: "INVALID_CURSOR"}
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return result, err
	}
	defer rollback(tx)
	authorized, err := s.snapshotAccess(ctx, tx, actor, request.Cursor)
	if err != nil {
		return result, err
	}
	var count int
	if err := tx.QueryRow(ctx, "SELECT count(*) FROM log_service_peer_snapshots WHERE subscription_id=$1 AND generation=$2 AND expires_at>clock_timestamp() AND state<>'revoked'", request.Cursor.SubscriptionID, request.Cursor.Generation).Scan(&count); err != nil {
		return result, err
	}
	var existing bool
	if err := tx.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM log_service_peer_snapshots WHERE id=$1 AND subscription_id=$2 AND generation=$3 AND peer_node_id=$4)", request.RequestID, request.Cursor.SubscriptionID, request.Cursor.Generation, actor.NodeID).Scan(&existing); err != nil {
		return result, err
	}
	if !existing && count >= 4 {
		return result, &app.Failure{Code: "RECEIVER_PAUSED"}
	}
	raw, _ := json.Marshal(authorized.scopes)
	tag, err := tx.Exec(ctx, "INSERT INTO log_service_peer_snapshots(id,subscription_id,generation,peer_node_id,scopes) VALUES($1,$2,$3,$4,$5) ON CONFLICT DO NOTHING", request.RequestID, request.Cursor.SubscriptionID, request.Cursor.Generation, actor.NodeID, string(raw))
	if err != nil {
		return result, err
	}
	if tag.RowsAffected() == 0 && !existing {
		return result, &app.Failure{Code: "IDENTITY_CONFLICT"}
	}
	if err := tx.Commit(ctx); err != nil {
		return result, err
	}
	return s.ReadSnapshot(ctx, actor, request.RequestID)
}

// snapshotForActor retains live authorization locks for one bounded artifact read or receipt commit.
func (s *Store) snapshotForActor(ctx context.Context, tx pgx.Tx, actor app.Principal, id string) (domain.SnapshotStatus, error) {
	result := domain.SnapshotStatus{ID: id}
	var cursor domain.Cursor
	var raw, scopes []byte
	var expired bool
	// Discover immutable membership first, then lock subscription before artifact to match cut/confirm ordering.
	err := tx.QueryRow(ctx, `SELECT subscription_id,generation FROM log_service_peer_snapshots WHERE id=$1 AND peer_node_id=$2`, id, actor.NodeID).Scan(&cursor.SubscriptionID, &cursor.Generation)
	if errors.Is(err, pgx.ErrNoRows) {
		return result, &app.Failure{Code: "NOT_FOUND"}
	}
	if err != nil {
		return result, err
	}
	cursor.Position = "0"
	auth, err := s.snapshotAccess(ctx, tx, actor, cursor)
	if err != nil {
		return result, err
	}
	if err := tx.QueryRow(ctx, `SELECT state,manifest,scopes,coalesce(error_code,''),expires_at<=clock_timestamp()
 FROM log_service_peer_snapshots WHERE id=$1 AND peer_node_id=$2 FOR SHARE`, id, actor.NodeID).Scan(&result.State, &raw, &scopes, &result.ErrorCode, &expired); err != nil {
		return result, err
	}
	current, _ := json.Marshal(auth.scopes)
	var same bool
	if err := tx.QueryRow(ctx, "SELECT $1::jsonb=$2::jsonb", string(scopes), string(current)).Scan(&same); err != nil {
		return result, err
	}
	if !same {
		return result, &app.Failure{Code: "SUBSCRIPTION_CHANGED"}
	}
	if expired || result.State == "revoked" {
		return result, &app.Failure{Code: "SNAPSHOT_REQUIRED"}
	}
	if len(raw) > 0 {
		result.Manifest = &domain.SnapshotManifest{}
		if json.Unmarshal(raw, result.Manifest) != nil || result.Manifest.Validate() != nil {
			return result, errors.New("stored snapshot manifest invalid")
		}
		for _, origin := range result.Manifest.Origins {
			if !allowsOrigin(auth.origins, origin) {
				return result, &app.Failure{Code: "FORBIDDEN"}
			}
		}
	}
	return result, nil
}

// ReadSnapshot returns progress or a verified immutable manifest; unfinished pages remain private.
func (s *Store) ReadSnapshot(ctx context.Context, actor app.Principal, id string) (domain.SnapshotStatus, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return domain.SnapshotStatus{}, err
	}
	defer rollback(tx)
	status, err := s.snapshotForActor(ctx, tx, actor, id)
	if err != nil {
		return status, err
	}
	return status, tx.Commit(ctx)
}

// ReadSnapshotPage rechecks scope, credential revocation and every delegated origin on every page.
func (s *Store) ReadSnapshotPage(ctx context.Context, actor app.Principal, id string, index int) (domain.SnapshotPage, error) {
	var page domain.SnapshotPage
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return page, err
	}
	defer rollback(tx)
	status, err := s.snapshotForActor(ctx, tx, actor, id)
	if err != nil {
		return page, err
	}
	if status.Manifest == nil || index < 0 || index >= len(status.Manifest.PageDigests) {
		return page, &app.Failure{Code: "INVALID_REQUEST"}
	}
	var raw []byte
	if err := tx.QueryRow(ctx, "SELECT content FROM log_service_peer_snapshot_pages WHERE snapshot_id=$1 AND page_index=$2", id, index).Scan(&raw); err != nil {
		return page, err
	}
	if json.Unmarshal(raw, &page) != nil || page.ValidateFor(*status.Manifest, index) != nil {
		return page, errors.New("stored snapshot page invalid")
	}
	return page, tx.Commit(ctx)
}

// ConfirmSnapshot establishes the baseline cursor only after the recipient confirms its atomic scoring receipt.
func (s *Store) ConfirmSnapshot(ctx context.Context, actor app.Principal, receipt domain.SnapshotReceipt) (domain.SnapshotReceipt, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return receipt, err
	}
	defer rollback(tx)
	status, err := s.snapshotForActor(ctx, tx, actor, receipt.SnapshotID)
	if err != nil {
		return receipt, err
	}
	if status.Manifest == nil || receipt.Digest != status.Manifest.Digest || receipt.Cursor != status.Manifest.Cursor {
		return receipt, &app.Failure{Code: "INVALID_REQUEST"}
	}
	position, _ := receipt.Cursor.PositionValue()
	if _, err := tx.Exec(ctx, `UPDATE log_service_peer_progress SET snapshot_required=false,received_position=greatest(received_position,$3),applied_position=greatest(applied_position,$3),updated_at=clock_timestamp() WHERE subscription_id=$1 AND generation=$2`, receipt.Cursor.SubscriptionID, receipt.Cursor.Generation, position); err != nil {
		return receipt, err
	}
	if _, err := tx.Exec(ctx, "UPDATE log_service_peer_subscriptions SET issued_position=greatest(issued_position,$3) WHERE id=$1 AND generation=$2", receipt.Cursor.SubscriptionID, receipt.Cursor.Generation, position); err != nil {
		return receipt, err
	}
	if _, err := tx.Exec(ctx, "UPDATE log_service_peer_snapshots SET installed_at=coalesce(installed_at,clock_timestamp()) WHERE id=$1", receipt.SnapshotID); err != nil {
		return receipt, err
	}
	return receipt, tx.Commit(ctx)
}

// claimSnapshotBuild leases one export and removes incomplete pages whose MVCC transaction cannot survive restart.
func (s *Store) claimSnapshotBuild(ctx context.Context) (*snapshotBuild, error) {
	if !s.CloudFeedEnabled || !s.SnapshotsEnabled {
		return nil, nil
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer rollback(tx)
	if _, err := tx.Exec(ctx, `UPDATE log_service_peer_snapshots SET state='needs_attention',claim_id=NULL,lease_expires_at=NULL,error_code='SNAPSHOT_BUILD_INTERRUPTED'
 WHERE state='building' AND lease_expires_at<=clock_timestamp() AND attempt_count>=max_attempts`); err != nil {
		return nil, err
	}
	var job snapshotBuild
	var raw []byte
	err = tx.QueryRow(ctx, `SELECT j.id,j.peer_node_id,j.subscription_id,j.generation,j.scopes,n.id FROM log_service_peer_snapshots j
 CROSS JOIN log_service_peer_nodes n JOIN log_service_control c ON c.singleton AND c.enabled
 WHERE n.is_local AND j.expires_at>clock_timestamp() AND j.attempt_count<j.max_attempts
 AND (j.state='requested' OR(j.state='building' AND j.lease_expires_at<=clock_timestamp()))
 ORDER BY j.created_at LIMIT 1 FOR UPDATE OF j SKIP LOCKED`).Scan(&job.ID, &job.PeerNodeID, &job.Cursor.SubscriptionID, &job.Cursor.Generation, &raw, &job.SourceNodeID)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if err := json.Unmarshal(raw, &job.Scopes); err != nil {
		return nil, err
	}
	job.ClaimID = integrations.NewID()
	job.Cursor.Position = "0"
	if _, err := tx.Exec(ctx, "DELETE FROM log_service_peer_snapshot_pages WHERE snapshot_id=$1", job.ID); err != nil {
		return nil, err
	}
	if _, err := tx.Exec(ctx, "UPDATE log_service_peer_snapshots SET state='building',claim_id=$2,lease_expires_at=clock_timestamp()+interval '120 seconds',attempt_count=attempt_count+1,replay_position=NULL WHERE id=$1", job.ID, job.ClaimID); err != nil {
		return nil, err
	}
	return &job, tx.Commit(ctx)
}

// snapshotCut serializes against feed publication and pins replay while the source MVCC view is copied.
func (s *Store) snapshotCut(ctx context.Context, job snapshotBuild) (domain.Cursor, error) {
	cursor := job.Cursor
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return cursor, err
	}
	defer rollback(tx)
	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended(current_database()||current_schema()||':cloud-publication',0))"); err != nil {
		return cursor, err
	}
	var position uint64
	err = tx.QueryRow(ctx, `SELECT sub.next_position-1 FROM log_service_peer_subscriptions sub
 JOIN log_service_peer_snapshots j ON j.subscription_id=sub.id AND j.generation=sub.generation
 WHERE j.id=$1 AND j.claim_id=$2 AND j.lease_expires_at>clock_timestamp() AND sub.revoked_at IS NULL AND sub.enabled
 AND sub.scopes=j.scopes AND sub.scopes=sub.scope_snapshot FOR UPDATE OF sub`, job.ID, job.ClaimID).Scan(&position)
	if err != nil {
		return cursor, err
	}
	cursor.Position = strconv.FormatUint(position, 10)
	if _, err := tx.Exec(ctx, "UPDATE log_service_peer_snapshots SET replay_position=$3 WHERE id=$1 AND claim_id=$2", job.ID, job.ClaimID, position); err != nil {
		return cursor, err
	}
	return cursor, tx.Commit(ctx)
}

// saveBuildPage stages one bounded page under the current lease; no partial artifact can be downloaded.
func (s *Store) saveBuildPage(ctx context.Context, job snapshotBuild, page domain.SnapshotPage) error {
	raw, err := json.Marshal(page)
	if err != nil {
		return err
	}
	tag, err := s.pool.Exec(ctx, `INSERT INTO log_service_peer_snapshot_pages(snapshot_id,page_index,digest,content)
 SELECT id,$3,$4,$5 FROM log_service_peer_snapshots WHERE id=$1 AND claim_id=$2 AND state='building' AND lease_expires_at>clock_timestamp()`, job.ID, job.ClaimID, page.Index, page.Digest, raw)
	if err == nil && tag.RowsAffected() != 1 {
		return errors.New("snapshot build lease lost")
	}
	return err
}

// completeSnapshotBuild verifies all staged pages and publishes the manifest as one durable state transition.
func (s *Store) completeSnapshotBuild(ctx context.Context, job snapshotBuild, manifest domain.SnapshotManifest) error {
	if err := manifest.Validate(); err != nil {
		return err
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer rollback(tx)
	rows, err := tx.Query(ctx, "SELECT content FROM log_service_peer_snapshot_pages WHERE snapshot_id=$1 ORDER BY page_index", job.ID)
	if err != nil {
		return err
	}
	count, items, bytes := 0, 0, 0
	for rows.Next() {
		var raw []byte
		var page domain.SnapshotPage
		if err := rows.Scan(&raw); err != nil {
			rows.Close()
			return err
		}
		if json.Unmarshal(raw, &page) != nil || page.ValidateFor(manifest, count) != nil {
			rows.Close()
			return errors.New("snapshot export integrity mismatch")
		}
		count++
		items += len(page.Items)
		bytes += len(raw)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	if count != len(manifest.PageDigests) || items != manifest.ItemCount || bytes != manifest.ByteCount {
		return errors.New("snapshot export totals mismatch")
	}
	raw, _ := json.Marshal(manifest)
	tag, err := tx.Exec(ctx, "UPDATE log_service_peer_snapshots SET state='ready',manifest=$3,claim_id=NULL,lease_expires_at=NULL,error_code=NULL WHERE id=$1 AND claim_id=$2 AND lease_expires_at>clock_timestamp() AND replay_position=$4", job.ID, job.ClaimID, string(raw), manifest.Cursor.Position)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return errors.New("snapshot build lease lost")
	}
	return tx.Commit(ctx)
}

// buildSnapshot exports one queued artifact and records a safe diagnostic if compatibility or bounds prevent recovery.
func (s *Store) buildSnapshot(ctx context.Context, source *Store) error {
	job, err := s.claimSnapshotBuild(ctx)
	if err != nil || job == nil {
		return err
	}
	manifest, err := source.ExportSnapshot(ctx, s, *job, func(page domain.SnapshotPage) error { return s.saveBuildPage(ctx, *job, page) })
	if err == nil {
		err = s.completeSnapshotBuild(ctx, *job, manifest)
	}
	if err != nil {
		var wait *app.ApplyFailure
		if errors.As(err, &wait) && wait.State == domain.Waiting {
			_, recordErr := s.pool.Exec(ctx, "UPDATE log_service_peer_snapshots SET state='requested',attempt_count=greatest(attempt_count-1,0),error_code=$3,claim_id=NULL,lease_expires_at=NULL WHERE id=$1 AND claim_id=$2", job.ID, job.ClaimID, wait.Code)
			return recordErr
		}
		_, recordErr := s.pool.Exec(ctx, "UPDATE log_service_peer_snapshots SET state='needs_attention',error_code='SNAPSHOT_BUILD_FAILED',claim_id=NULL,lease_expires_at=NULL WHERE id=$1 AND claim_id=$2", job.ID, job.ClaimID)
		if recordErr != nil {
			return recordErr
		}
	}
	return err
}

var _ app.Snapshots = (*Store)(nil)

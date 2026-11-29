package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jawimanagement/log-services/internal/application/integrations"
	app "github.com/jawimanagement/log-services/internal/application/peersync"
	domain "github.com/jawimanagement/log-services/internal/domain/peersync"
)

// ClaimBaseline queues opted-in snapshot-required pulls and leases one resumable stage.
func (s *Store) ClaimBaseline(ctx context.Context, worker string) (*app.BaselineWork, error) {
	if !s.SnapshotsEnabled {
		return nil, nil
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer rollback(tx)
	var enabled, locked bool
	if err := tx.QueryRow(ctx, "SELECT enabled FROM log_service_control WHERE singleton FOR SHARE").Scan(&enabled); err != nil || !enabled {
		return nil, err
	}
	if err := tx.QueryRow(ctx, "SELECT pg_try_advisory_xact_lock(hashtextextended(current_database()||current_schema()||':baseline-client',0))").Scan(&locked); err != nil || !locked {
		return nil, err
	}
	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended(current_database()||current_schema()||':baseline-admission',0))"); err != nil {
		return nil, err
	}
	// Lost leases spend one interrupted execution; durable download/application checkpoints remain available.
	if _, err := tx.Exec(ctx, `UPDATE log_service_peer_snapshot_installs SET attempt_count=attempt_count+1,
 state=CASE WHEN attempt_count+1>=max_attempts THEN 'needs_attention' ELSE state END,
 claim_id=NULL,lease_expires_at=NULL,error_code='SNAPSHOT_INTERRUPTED'
 WHERE claim_id IS NOT NULL AND lease_expires_at<=clock_timestamp()`); err != nil {
		return nil, err
	}
	rows, err := tx.Query(ctx, `SELECT p.id,p.scopes FROM log_service_peer_pulls p WHERE p.snapshot_required AND p.enabled AND p.revoked_at IS NULL AND NOT EXISTS(SELECT 1 FROM log_service_peer_snapshot_installs i WHERE i.pull_id=p.id AND i.state<>'complete') ORDER BY p.id LIMIT 10 FOR UPDATE OF p SKIP LOCKED`)
	if err != nil {
		return nil, err
	}
	type pending struct {
		id  string
		raw []byte
	}
	jobs := []pending{}
	for rows.Next() {
		var p pending
		if err := rows.Scan(&p.id, &p.raw); err != nil {
			rows.Close()
			return nil, err
		}
		jobs = append(jobs, p)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return nil, err
	}
	for _, p := range jobs {
		if _, err := tx.Exec(ctx, "INSERT INTO log_service_peer_snapshot_installs(id,pull_id,scopes) VALUES($1,$2,$3)", integrations.NewID(), p.id, string(p.raw)); err != nil {
			return nil, err
		}
	}
	var work app.BaselineWork
	var raw []byte
	var received uint64
	err = tx.QueryRow(ctx, `SELECT i.id,i.pull_id,p.peer_node_id,i.state,i.manifest,i.downloaded_pages,p.subscription_id,p.generation,p.received_position
 FROM log_service_peer_snapshot_installs i JOIN log_service_peer_pulls p ON p.id=i.pull_id
 WHERE i.state NOT IN ('complete','needs_attention') AND i.next_attempt_at<=clock_timestamp() AND (i.claim_id IS NULL OR i.lease_expires_at<=clock_timestamp())
 AND p.snapshot_required AND p.enabled AND p.revoked_at IS NULL AND i.scopes=p.scopes AND `+pullConfigMatches+`
 ORDER BY i.next_attempt_at,i.created_at LIMIT 1 FOR UPDATE OF i SKIP LOCKED`).Scan(&work.ID, &work.PullID, &work.PeerNodeID, &work.State, &raw, &work.NextPage, &work.Cursor.SubscriptionID, &work.Cursor.Generation, &received)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, tx.Commit(ctx)
	}
	if err != nil {
		return nil, err
	}
	work.Cursor = pullReceipt(work.Cursor.SubscriptionID, work.Cursor.Generation, received, received).Received
	if len(raw) > 0 {
		work.Manifest = &domain.SnapshotManifest{}
		if json.Unmarshal(raw, work.Manifest) != nil || work.Manifest.Validate() != nil {
			return nil, errors.New("invalid staged manifest")
		}
	}
	work.ClaimID = integrations.NewID()
	if _, err := tx.Exec(ctx, "UPDATE log_service_peer_snapshot_installs SET claim_id=$2,lease_expires_at=clock_timestamp()+interval '120 seconds' WHERE id=$1", work.ID, work.ClaimID); err != nil {
		return nil, err
	}
	return &work, tx.Commit(ctx)
}

// baselineGuard fences stale workers and frozen pull settings while checking the live peer and origin grant.
func (s *Store) baselineGuard(ctx context.Context, tx pgx.Tx, w app.BaselineWork) error {
	var enabled, active, unchanged bool
	var grantRaw, scopeRaw []byte
	var origins []string
	var local string
	if err := tx.QueryRow(ctx, "SELECT enabled FROM log_service_control WHERE singleton FOR SHARE").Scan(&enabled); err != nil {
		return err
	}
	err := tx.QueryRow(ctx, `SELECT p.enabled AND p.revoked_at IS NULL AND peer.enabled AND peer.revoked_at IS NULL AND c.revoked_at IS NULL AND g.enabled AND g.revoked_at IS NULL,
 `+pullConfigMatches+` AND p.scopes=i.scopes,p.scopes,g.scopes,g.origin_node_ids,n.id
 FROM log_service_peer_snapshot_installs i JOIN log_service_peer_pulls p ON p.id=i.pull_id
 JOIN log_service_peers peer ON peer.node_id=p.peer_node_id JOIN log_service_peer_credentials c ON c.id=p.credential_revision_id AND c.peer_node_id=peer.node_id
 JOIN log_service_peer_inbound_grants g ON g.id=p.inbound_grant_revision_id AND g.peer_node_id=peer.node_id
 CROSS JOIN log_service_peer_nodes n WHERE i.id=$1 AND i.claim_id=$2 AND i.lease_expires_at>clock_timestamp() AND n.is_local
 AND p.id=$3 AND p.peer_node_id=$4 AND p.subscription_id=$5 AND p.generation=$6 AND p.snapshot_required
 FOR UPDATE OF i FOR SHARE OF p,peer,c,g`, w.ID, w.ClaimID, w.PullID, w.PeerNodeID, w.Cursor.SubscriptionID, w.Cursor.Generation).Scan(&active, &unchanged, &scopeRaw, &grantRaw, &origins, &local)
	if errors.Is(err, pgx.ErrNoRows) {
		return &app.DeliveryFailure{Code: "STALE_BASELINE_CLAIM", Waiting: true}
	}
	if err != nil {
		return err
	}
	if !active {
		return &app.DeliveryFailure{Code: "SNAPSHOT_AUTHORIZATION_REVOKED", Attention: true}
	}
	if !enabled {
		return &app.DeliveryFailure{Code: "PROCESSING_PAUSED", Waiting: true}
	}
	if !unchanged {
		return &app.DeliveryFailure{Code: "PULL_CONFIGURATION_CHANGED", Attention: true}
	}
	var scopes, grants []domain.Scope
	if json.Unmarshal(scopeRaw, &scopes) != nil || json.Unmarshal(grantRaw, &grants) != nil || domain.ValidateEventScopes(scopes) != nil || domain.ValidateEventScopes(grants) != nil {
		return &app.DeliveryFailure{Code: "PULL_CONFIGURATION_CHANGED", Attention: true}
	}
	for _, scope := range scopes {
		if !domain.AllowsEvent(grants, scope.EventID) {
			return &app.DeliveryFailure{Code: "SNAPSHOT_SCOPE_REVOKED", Attention: true}
		}
	}
	if w.Manifest != nil {
		a, _ := json.Marshal(w.Manifest.Scopes)
		b, _ := json.Marshal(scopes)
		if !sameJSON(a, b) || w.Manifest.TargetNodeID != local || w.Manifest.SourceNodeID != w.PeerNodeID || w.Manifest.ID != w.ID || w.Manifest.Cursor.SubscriptionID != w.Cursor.SubscriptionID || w.Manifest.Cursor.Generation != w.Cursor.Generation {
			return &app.DeliveryFailure{Code: "SNAPSHOT_SCOPE_MISMATCH", Attention: true}
		}
		for _, origin := range w.Manifest.Origins {
			if !allowsOrigin(origins, origin) {
				return &app.DeliveryFailure{Code: "SNAPSHOT_ORIGIN_REVOKED", Attention: true}
			}
		}
	}
	return nil
}

// SaveSnapshotStatus accepts only the requested immutable manifest before starting durable page transfer.
func (s *Store) SaveSnapshotStatus(ctx context.Context, w app.BaselineWork, status domain.SnapshotStatus) error {
	if status.ID != w.ID {
		return &app.DeliveryFailure{Code: "INVALID_SNAPSHOT_RESPONSE"}
	}
	state := "waiting"
	var raw any
	switch status.State {
	case "requested", "building":
		if status.Manifest != nil {
			return &app.DeliveryFailure{Code: "INVALID_SNAPSHOT_RESPONSE"}
		}
	case "ready":
		if status.Manifest == nil || status.Manifest.Validate() != nil {
			return &app.DeliveryFailure{Code: "INVALID_SNAPSHOT_RESPONSE"}
		}
		w.Manifest = status.Manifest
		encoded, _ := json.Marshal(status.Manifest)
		raw = string(encoded)
		state = "downloading"
	case "needs_attention", "revoked":
		return &app.DeliveryFailure{Code: "REMOTE_SNAPSHOT_UNAVAILABLE", Attention: true}
	default:
		return &app.DeliveryFailure{Code: "INVALID_SNAPSHOT_RESPONSE"}
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer rollback(tx)
	if err := s.baselineGuard(ctx, tx, w); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, "UPDATE log_service_peer_snapshot_installs SET state=$3,manifest=$4,claim_id=NULL,lease_expires_at=NULL,next_attempt_at=clock_timestamp()+interval '1 second',error_code=NULL WHERE id=$1 AND claim_id=$2", w.ID, w.ClaimID, state, raw); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// SaveSnapshotPage commits verified content and its next-page checkpoint atomically.
func (s *Store) SaveSnapshotPage(ctx context.Context, w app.BaselineWork, page domain.SnapshotPage) error {
	if w.Manifest == nil || page.ValidateFor(*w.Manifest, w.NextPage) != nil {
		return &app.DeliveryFailure{Code: "INVALID_SNAPSHOT_PAGE"}
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer rollback(tx)
	if err := s.baselineGuard(ctx, tx, w); err != nil {
		return err
	}
	raw, _ := json.Marshal(page)
	if _, err := tx.Exec(ctx, "INSERT INTO log_service_peer_snapshot_downloads(install_id,page_index,digest,content) VALUES($1,$2,$3,$4)", w.ID, page.Index, page.Digest, raw); err != nil {
		return err
	}
	state := "downloading"
	if w.NextPage+1 == len(w.Manifest.PageDigests) {
		state = "applying"
	}
	tag, err := tx.Exec(ctx, "UPDATE log_service_peer_snapshot_installs SET downloaded_pages=downloaded_pages+1,downloaded_bytes=downloaded_bytes+$3,state=$4,claim_id=NULL,lease_expires_at=NULL,next_attempt_at=clock_timestamp(),attempt_count=0,connection_waits=0,error_code=NULL WHERE id=$1 AND claim_id=$2 AND downloaded_pages=$5", w.ID, w.ClaimID, len(raw), state, w.NextPage)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return &app.DeliveryFailure{Code: "STALE_BASELINE_PAGE", Waiting: true}
	}
	return tx.Commit(ctx)
}

// SnapshotItems revalidates all persisted pages and totals before exposing a bounded baseline to scoring storage.
func (s *Store) SnapshotItems(ctx context.Context, w app.BaselineWork) ([]domain.SnapshotItem, error) {
	if w.Manifest == nil {
		return nil, baselineConflict("SNAPSHOT_INTEGRITY_ERROR")
	}
	rows, err := s.pool.Query(ctx, "SELECT content FROM log_service_peer_snapshot_downloads WHERE install_id=$1 ORDER BY page_index", w.ID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := []domain.SnapshotItem{}
	count, bytes := 0, 0
	for rows.Next() {
		var raw []byte
		var page domain.SnapshotPage
		if err := rows.Scan(&raw); err != nil {
			return nil, err
		}
		if json.Unmarshal(raw, &page) != nil || page.ValidateFor(*w.Manifest, count) != nil {
			return nil, baselineConflict("SNAPSHOT_INTEGRITY_ERROR")
		}
		count++
		bytes += len(raw)
		if bytes > domain.MaxSnapshotBytes || len(result)+len(page.Items) > domain.MaxSnapshotItems {
			return nil, baselineConflict("SNAPSHOT_TOO_LARGE")
		}
		result = append(result, page.Items...)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if count != len(w.Manifest.PageDigests) || bytes != w.Manifest.ByteCount || len(result) != w.Manifest.ItemCount {
		return nil, baselineConflict("SNAPSHOT_INTEGRITY_ERROR")
	}
	return result, nil
}

// ProtectBaseline retains live authorization and freezes competing application claims during the final scoring merge.
func (s *Store) ProtectBaseline(ctx context.Context, w app.BaselineWork, run func() error) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer rollback(tx)
	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended(current_database()||current_schema()||':baseline-admission',0))"); err != nil {
		return err
	}
	if err := s.baselineGuard(ctx, tx, w); err != nil {
		return err
	}
	events := []string{}
	for _, scope := range w.Manifest.Scopes {
		events = append(events, scope.EventID)
	}
	var applying bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM log_service_peer_applications a JOIN log_service_peer_groups g USING(origin_node_id,group_id) WHERE g.event_id=ANY($1) AND a.state='applying')`, events).Scan(&applying); err != nil {
		return err
	}
	if applying {
		return &app.DeliveryFailure{Code: "SNAPSHOT_WAITING_APPLICATION", Waiting: true}
	}
	if err := run(); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// MarkBaselineInstalled reconciles accepted original groups covered by exact snapshot proofs before confirming the cloud cut.
func (s *Store) MarkBaselineInstalled(ctx context.Context, w app.BaselineWork, receipt domain.SnapshotReceipt) error {
	if w.Manifest == nil || receipt.SnapshotID != w.ID || receipt.Digest != w.Manifest.Digest || receipt.Cursor != w.Manifest.Cursor {
		return baselineConflict("SNAPSHOT_RECEIPT_CONFLICT")
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer rollback(tx)
	if err := s.baselineGuard(ctx, tx, w); err != nil {
		return err
	}
	// Digest equality is essential: a vector alone does not prove that a particular accepted payload was installed.
	if _, err := tx.Exec(ctx, `WITH proofs AS (
 SELECT item->>'origin_node_id' origin,item->>'group_id' group_id,item->>'digest' digest
 FROM log_service_peer_snapshot_downloads d CROSS JOIN LATERAL jsonb_array_elements(convert_from(d.content,'UTF8')::jsonb->'items') item
 WHERE d.install_id=$1 AND item->>'kind'='receipt'
 ), covered AS (
 UPDATE log_service_peer_applications a SET state='applied',applied_at=coalesce(applied_at,clock_timestamp()),claim_id=NULL,lease_expires_at=NULL,error_code=NULL
 FROM log_service_peer_groups g JOIN proofs r ON r.origin=g.origin_node_id AND r.group_id=g.group_id AND r.digest=g.digest
 WHERE a.origin_node_id=g.origin_node_id AND a.group_id=g.group_id AND a.state<>'applied' RETURNING a.origin_node_id,a.group_id
 ) UPDATE log_service_peer_forwarding f SET state='queued' FROM covered c WHERE f.origin_node_id=c.origin_node_id AND f.group_id=c.group_id AND f.state='blocked_application'`, w.ID); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, "UPDATE log_service_peer_snapshot_installs SET state='acknowledging',claim_id=NULL,lease_expires_at=NULL,next_attempt_at=clock_timestamp(),error_code=NULL WHERE id=$1 AND claim_id=$2", w.ID, w.ClaimID); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// CompleteBaseline advances replay only after the remote receipt is durable, retaining staged pages for crash reconciliation.
func (s *Store) CompleteBaseline(ctx context.Context, w app.BaselineWork, receipt domain.SnapshotReceipt) error {
	if w.Manifest == nil || receipt.SnapshotID != w.ID || receipt.Digest != w.Manifest.Digest || receipt.Cursor != w.Manifest.Cursor {
		return baselineConflict("SNAPSHOT_RECEIPT_CONFLICT")
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer rollback(tx)
	if err := s.baselineGuard(ctx, tx, w); err != nil {
		return err
	}
	cut, _ := receipt.Cursor.PositionValue()
	tag, err := tx.Exec(ctx, `UPDATE log_service_peer_pulls SET baseline_position=$2,received_position=$2,applied_position=$2,acknowledged_received=$2,acknowledged_applied=$2,
 snapshot_required=false,needs_attention=false,error_code=NULL,next_poll_at=clock_timestamp(),attempt_count=0,connection_waits=0 WHERE id=$1 AND received_position<=$2 AND applied_position<=$2 AND claim_id IS NULL`, w.PullID, cut)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return baselineConflict("SNAPSHOT_TARGET_AHEAD")
	}
	if _, err := tx.Exec(ctx, "UPDATE log_service_peer_snapshot_installs SET state='complete',completed_at=clock_timestamp(),claim_id=NULL,lease_expires_at=NULL,error_code=NULL WHERE id=$1 AND claim_id=$2", w.ID, w.ClaimID); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// FailBaseline preserves checkpoints and separates offline waits from the configured three-attempt failure budget.
func (s *Store) FailBaseline(ctx context.Context, w app.BaselineWork, f app.DeliveryFailure) error {
	delay := max(5*time.Second, min(300*time.Second, f.RetryAfter))
	increment := 1
	if f.Waiting {
		increment = 0
	}
	_, err := s.pool.Exec(ctx, `UPDATE log_service_peer_snapshot_installs SET attempt_count=attempt_count+$3,connection_waits=connection_waits+$4,
 state=CASE WHEN $5 OR attempt_count+$3>=max_attempts THEN 'needs_attention' ELSE state END,
 next_attempt_at=clock_timestamp()+$6::interval,error_code=$7,claim_id=NULL,lease_expires_at=NULL WHERE id=$1 AND claim_id=$2`, w.ID, w.ClaimID, increment, 1-increment, f.Attention || f.Revoked, delay.String(), f.Code)
	return err
}

var _ app.BaselineLedger = (*Store)(nil)

package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/jackc/pgx/v5"
	"github.com/jawimanagement/log-services/internal/application/integrations"
	app "github.com/jawimanagement/log-services/internal/application/peerconfig"
)

// peerConfigurationLock serializes short edits without holding locks during connection probes.
func peerConfigurationLock(ctx context.Context, tx pgx.Tx) error {
	_, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended(current_database()||current_schema()||':peer-configuration',0))")
	return err
}

// auditPeerConfig records only action/actor/identity metadata, never credentials or settings bodies.
func auditPeerConfig(ctx context.Context, tx pgx.Tx, actor, action, id string) error {
	_, err := tx.Exec(ctx, "INSERT INTO log_service_peer_config_audit(id,actor_id,action,reference_id) VALUES($1,$2,$3,$4)", integrations.NewID(), actor, action, id)
	return err
}

// ReadConfiguration selects the current revision and bounded safe views; encrypted secrets never enter this projection.
func (s *Store) ReadConfiguration(ctx context.Context) (app.Configuration, error) {
	result := app.Configuration{Peers: []app.PeerView{}}
	var local app.LocalView
	var capabilities []byte
	err := s.pool.QueryRow(ctx, `SELECT n.id,n.name,to_jsonb(n.capabilities),coalesce(c.revision_id,'') FROM log_service_peer_nodes n LEFT JOIN log_service_peer_node_config c ON c.node_id=n.id WHERE n.is_local`).Scan(&local.ID, &local.Name, &capabilities, &local.RevisionID)
	if err == nil {
		if err := json.Unmarshal(capabilities, &local.Capabilities); err != nil {
			return result, err
		}
		result.Local = &local
	} else if !errors.Is(err, pgx.ErrNoRows) {
		return result, err
	}
	rows, err := s.pool.Query(ctx, peerViewSelect+" ORDER BY n.name,n.id LIMIT 100")
	if err != nil {
		return result, err
	}
	defer rows.Close()
	for rows.Next() {
		view, err := scanPeerView(rows)
		if err != nil {
			return result, err
		}
		result.Peers = append(result.Peers, view)
	}
	return result, rows.Err()
}

const peerViewSelect = `SELECT n.id,n.name,to_jsonb(n.capabilities),p.endpoint,coalesce(r.id,''),coalesce(r.event_ids,'{}'),coalesce(r.origin_node_ids,'{}'),p.enabled,p.revoked_at IS NOT NULL,
 r.credential_revision_id IS NOT NULL,EXISTS(SELECT 1 FROM log_service_peer_inbound_credentials c WHERE c.peer_node_id=p.node_id AND c.revoked_at IS NULL AND(c.expires_at IS NULL OR c.expires_at>clock_timestamp())),r.tested_at,r.test_code
 FROM log_service_peers p JOIN log_service_peer_nodes n ON n.id=p.node_id LEFT JOIN log_service_peer_config_revisions r ON r.id=p.config_revision_id`

// scanPeerView shares one exact safe column contract between list/detail reads.
func scanPeerView(row interface{ Scan(...any) error }) (app.PeerView, error) {
	var view app.PeerView
	var capabilities []byte
	err := row.Scan(&view.ID, &view.Name, &capabilities, &view.Endpoint, &view.RevisionID, &view.EventIDs, &view.OriginNodeIDs, &view.Enabled, &view.Revoked, &view.HasOutboundToken, &view.HasInboundToken, &view.TestedAt, &view.TestCode)
	if err == nil {
		err = json.Unmarshal(capabilities, &view.Capabilities)
	}
	return view, err
}

// SaveLocalNode keeps the configured ID immutable and prevents capability edits once distributed traffic exists.
func (s *Store) SaveLocalNode(ctx context.Context, id string, input app.LocalSettings, actor string) (app.LocalView, error) {
	result := app.LocalView{ID: id, Name: input.Name, Capabilities: input.Capabilities, RevisionID: integrations.NewID()}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return result, err
	}
	defer rollback(tx)
	if err := peerConfigurationLock(ctx, tx); err != nil {
		return result, err
	}
	var oldID, revision string
	var same bool
	raw, _ := json.Marshal(input.Capabilities)
	err = tx.QueryRow(ctx, `SELECT n.id,coalesce(c.revision_id,''),to_jsonb(n.capabilities)=$1::jsonb FROM log_service_peer_nodes n LEFT JOIN log_service_peer_node_config c ON c.node_id=n.id WHERE n.is_local FOR UPDATE OF n`, string(raw)).Scan(&oldID, &revision, &same)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return result, err
	}
	if oldID != "" && (oldID != id || revision != input.BaseRevisionID) {
		return result, &app.Error{Status: 409, Code: "REVISION_CHANGED", Message: "Reload the established local node identity"}
	}
	if oldID == "" && input.BaseRevisionID != "" {
		return result, &app.Error{Status: 409, Code: "REVISION_CHANGED", Message: "The local node configuration changed"}
	}
	if oldID != "" && !same {
		var used bool
		if err := tx.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM log_service_peer_groups) OR EXISTS(SELECT 1 FROM log_service_peers WHERE enabled) OR EXISTS(SELECT 1 FROM log_service_peer_subscriptions WHERE revoked_at IS NULL)").Scan(&used); err != nil {
			return result, err
		}
		if used {
			return result, &app.Error{Status: 409, Code: "NODE_IN_USE", Message: "Pause and review distributed configuration before changing node capabilities"}
		}
	}
	if _, err := tx.Exec(ctx, "INSERT INTO log_service_peer_nodes(id,name,capabilities,is_local) VALUES($1,$2,ARRAY(SELECT jsonb_array_elements_text($3::jsonb)),true) ON CONFLICT(id) DO UPDATE SET name=excluded.name,capabilities=excluded.capabilities WHERE log_service_peer_nodes.is_local", id, input.Name, string(raw)); err != nil {
		return result, err
	}
	var isLocal bool
	if err := tx.QueryRow(ctx, "SELECT is_local FROM log_service_peer_nodes WHERE id=$1", id).Scan(&isLocal); err != nil {
		return result, err
	}
	if !isLocal {
		return result, &app.Error{Status: 409, Code: "NODE_ID_IN_USE", Message: "This source identity is already registered as a remote node"}
	}
	if _, err := tx.Exec(ctx, "INSERT INTO log_service_peer_node_config(singleton,node_id,revision_id,updated_by) VALUES(true,$1,$2,$3) ON CONFLICT(singleton) DO UPDATE SET revision_id=excluded.revision_id,updated_by=excluded.updated_by,updated_at=clock_timestamp()", id, result.RevisionID, actor); err != nil {
		return result, err
	}
	if err := auditPeerConfig(ctx, tx, actor, "local_node_saved", result.RevisionID); err != nil {
		return result, err
	}
	return result, tx.Commit(ctx)
}

// SavePeerDraft creates an immutable draft and retains older credentials/revisions for frozen delivery obligations.
func (s *Store) SavePeerDraft(ctx context.Context, write app.DraftWrite) (app.PeerView, error) {
	input := write.Settings
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return app.PeerView{}, err
	}
	defer rollback(tx)
	if err := peerConfigurationLock(ctx, tx); err != nil {
		return app.PeerView{}, err
	}
	var revision string
	var active, revoked bool
	err = tx.QueryRow(ctx, "SELECT coalesce(config_revision_id,''),enabled,revoked_at IS NOT NULL FROM log_service_peers WHERE node_id=$1 FOR UPDATE", input.ID).Scan(&revision, &active, &revoked)
	exists := err == nil
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return app.PeerView{}, err
	}
	if revision != input.BaseRevisionID {
		return app.PeerView{}, &app.Error{Status: 409, Code: "REVISION_CHANGED", Message: "Reload the changed peer revision"}
	}
	if active || revoked {
		return app.PeerView{}, &app.Error{Status: 409, Code: "PEER_NOT_EDITABLE", Message: "Pause an active connection before editing; revoked peers require reviewed recovery"}
	}
	var count int
	if err := tx.QueryRow(ctx, "SELECT count(*) FROM log_service_peers").Scan(&count); err != nil {
		return app.PeerView{}, err
	}
	if !exists && count >= 100 {
		return app.PeerView{}, &app.Error{Status: 409, Code: "PEER_CAPACITY", Message: "Peer configuration capacity reached"}
	}
	raw, _ := json.Marshal(input.Capabilities)
	tag, err := tx.Exec(ctx, "INSERT INTO log_service_peer_nodes(id,name,capabilities,is_local) VALUES($1,$2,ARRAY(SELECT jsonb_array_elements_text($3::jsonb)),false) ON CONFLICT(id) DO UPDATE SET name=excluded.name,capabilities=excluded.capabilities WHERE NOT log_service_peer_nodes.is_local", input.ID, input.Name, string(raw))
	if err != nil {
		return app.PeerView{}, err
	}
	if tag.RowsAffected() != 1 {
		return app.PeerView{}, &app.Error{Status: 409, Code: "NODE_ID_IN_USE", Message: "A local node cannot be configured as a peer"}
	}
	if _, err := tx.Exec(ctx, "INSERT INTO log_service_peers(node_id,endpoint) VALUES($1,$2) ON CONFLICT(node_id) DO UPDATE SET endpoint=excluded.endpoint", input.ID, input.Endpoint); err != nil {
		return app.PeerView{}, err
	}
	if len(write.Ciphertext) > 0 {
		if _, err := tx.Exec(ctx, "INSERT INTO log_service_peer_credentials(id,peer_node_id,secret_ciphertext) VALUES($1,$2,$3)", write.CredentialID, input.ID, write.Ciphertext); err != nil {
			return app.PeerView{}, err
		}
	}
	if _, err := tx.Exec(ctx, "INSERT INTO log_service_peer_config_revisions(id,peer_node_id,credential_revision_id,endpoint,event_ids,origin_node_ids,created_by) VALUES($1,$2,nullif($3,''),$4,$5,$6,$7)", write.RevisionID, input.ID, write.CredentialID, input.Endpoint, input.EventIDs, input.OriginNodeIDs, write.ActorID); err != nil {
		return app.PeerView{}, err
	}
	if _, err := tx.Exec(ctx, "UPDATE log_service_peers SET config_revision_id=$2 WHERE node_id=$1", input.ID, write.RevisionID); err != nil {
		return app.PeerView{}, err
	}
	if err := auditPeerConfig(ctx, tx, write.ActorID, "peer_draft_saved", write.RevisionID); err != nil {
		return app.PeerView{}, err
	}
	view, err := scanPeerView(tx.QueryRow(ctx, peerViewSelect+" WHERE p.node_id=$1", input.ID))
	if err != nil {
		return view, err
	}
	return view, tx.Commit(ctx)
}

// LoadPeerDraft resolves the exact current credential internally without exposing its bytes through configuration reads.
func (s *Store) LoadPeerDraft(ctx context.Context, id string) (app.StoredDraft, error) {
	var result app.StoredDraft
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return result, err
	}
	defer rollback(tx)
	var peer string
	if err := tx.QueryRow(ctx, "SELECT node_id FROM log_service_peers WHERE node_id=$1 FOR SHARE", id).Scan(&peer); errors.Is(err, pgx.ErrNoRows) {
		return result, &app.Error{Status: 404, Code: "PEER_NOT_FOUND", Message: "Peer configuration not found"}
	} else if err != nil {
		return result, err
	}
	result.View, err = scanPeerView(tx.QueryRow(ctx, peerViewSelect+" WHERE p.node_id=$1", id))
	if errors.Is(err, pgx.ErrNoRows) {
		return result, &app.Error{Status: 404, Code: "PEER_NOT_FOUND", Message: "Peer configuration not found"}
	}
	if err != nil {
		return result, err
	}
	err = tx.QueryRow(ctx, "SELECT c.id,c.secret_ciphertext FROM log_service_peers p JOIN log_service_peer_config_revisions r ON r.id=p.config_revision_id JOIN log_service_peer_credentials c ON c.id=r.credential_revision_id AND c.peer_node_id=p.node_id AND c.revoked_at IS NULL WHERE p.node_id=$1", id).Scan(&result.CredentialID, &result.Ciphertext)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return result, err
	}
	return result, tx.Commit(ctx)
}

// RecordPeerProbe refuses to attach a late network result to a replacement revision.
func (s *Store) RecordPeerProbe(ctx context.Context, id, revision string, result app.ProbeResult, actor string) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer rollback(tx)
	tag, err := tx.Exec(ctx, "UPDATE log_service_peer_config_revisions r SET tested_at=clock_timestamp(),test_code=$3,identity_verified=$4 FROM log_service_peers p WHERE p.node_id=$1 AND p.config_revision_id=$2 AND r.id=p.config_revision_id", id, revision, result.Code, result.Passed)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return &app.Error{Status: 409, Code: "REVISION_CHANGED", Message: "Peer changed while its connection was tested"}
	}
	if err := auditPeerConfig(ctx, tx, actor, "peer_identity_tested", revision); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// IssuePeerCredential hashes one new incoming token and revokes prior incoming tokens; the peer remains disabled until reviewed activation.
func (s *Store) IssuePeerCredential(ctx context.Context, id string, credential app.Credential, hash []byte, actor string) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer rollback(tx)
	if err := peerConfigurationLock(ctx, tx); err != nil {
		return err
	}
	var enabled bool
	if err := tx.QueryRow(ctx, "SELECT enabled FROM log_service_peers WHERE node_id=$1 FOR UPDATE", id).Scan(&enabled); err != nil {
		return err
	}
	if enabled {
		return &app.Error{Status: 409, Code: "PEER_ACTIVE", Message: "Pause the peer before replacing its incoming credential"}
	}
	if _, err := tx.Exec(ctx, "UPDATE log_service_peer_inbound_credentials SET revoked_at=clock_timestamp() WHERE peer_node_id=$1 AND revoked_at IS NULL", id); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, "INSERT INTO log_service_peer_inbound_credentials(id,peer_node_id,token_hash,expires_at) VALUES($1,$2,$3,$4)", credential.ID, id, hash, credential.ExpiresAt); err != nil {
		return err
	}
	if err := auditPeerConfig(ctx, tx, actor, "incoming_credential_issued", credential.ID); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// PausePeer fences current network authorization while retaining pending work, routes and generation history.
func (s *Store) PausePeer(ctx context.Context, id, actor string) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer rollback(tx)
	tag, err := tx.Exec(ctx, "UPDATE log_service_peers SET enabled=false WHERE node_id=$1", id)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return &app.Error{Status: 404, Code: "PEER_NOT_FOUND", Message: "Peer configuration not found"}
	}
	if err := auditPeerConfig(ctx, tx, actor, "peer_paused", id); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

var _ app.Store = (*Store)(nil)

// RetryForward retains attempt history and checks the original route before resetting an attention-required delivery.
func (s *Store) RetryForward(ctx context.Context, id, actor string) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer rollback(tx)
	tag, err := tx.Exec(ctx, `UPDATE log_service_peer_forwarding f SET state='queued',retry_cycle=retry_cycle+1,attempt_count=0,connection_failures=0,last_error_code=NULL,next_attempt_at=clock_timestamp()
 FROM log_service_peer_routes r JOIN log_service_peers p ON p.node_id=r.peer_node_id
 JOIN log_service_peer_credentials c ON c.id=r.credential_revision_id AND c.peer_node_id=p.node_id
 WHERE f.id=$1 AND f.route_revision_id=r.id AND f.state='needs_attention' AND f.claim_id IS NULL
 AND r.enabled AND r.revoked_at IS NULL AND p.enabled AND p.revoked_at IS NULL AND c.revoked_at IS NULL
 AND f.endpoint_snapshot=p.endpoint AND f.credential_revision_id=c.id
 AND EXISTS(SELECT 1 FROM log_service_peer_applications a WHERE a.origin_node_id=f.origin_node_id AND a.group_id=f.group_id AND a.state='applied')`, id)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return &app.Error{Status: 409, Code: "RETRY_NOT_AVAILABLE", Message: "Retry requires a failed undelivered group on the unchanged enabled destination; repair configuration before retrying"}
	}
	if err := auditPeerConfig(ctx, tx, actor, "peer_forward_retry", id); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

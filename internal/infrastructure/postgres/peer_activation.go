package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"slices"

	"github.com/jackc/pgx/v5"
	"github.com/jawimanagement/log-services/internal/application/integrations"
	app "github.com/jawimanagement/log-services/internal/application/peerconfig"
)

// ActivatePeer commits route, grant and cloud feed revisions with peer enablement and one audit entry.
// Unchanged enabled revisions are reused so frozen obligations keep their destination; changed scopes,
// origins or credentials create a new revision and disable the previous one.
func (s *Store) ActivatePeer(ctx context.Context, write app.ActivationWrite) (app.ActivationResult, error) {
	var result app.ActivationResult
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return result, err
	}
	defer rollback(tx)
	if err := peerConfigurationLock(ctx, tx); err != nil {
		return result, err
	}
	var enabled, revoked, verified bool
	var revision, credential, endpoint string
	var events, origins []string
	err = tx.QueryRow(ctx, `SELECT p.enabled,p.revoked_at IS NOT NULL,p.endpoint,coalesce(p.config_revision_id,''),coalesce(r.credential_revision_id,''),r.identity_verified,r.event_ids,r.origin_node_ids
 FROM log_service_peers p JOIN log_service_peer_config_revisions r ON r.id=p.config_revision_id WHERE p.node_id=$1 FOR UPDATE OF p`, write.PeerID).
		Scan(&enabled, &revoked, &endpoint, &revision, &credential, &verified, &events, &origins)
	if errors.Is(err, pgx.ErrNoRows) {
		return result, &app.Error{Status: 404, Code: "PEER_NOT_FOUND", Message: "Peer configuration not found"}
	}
	if err != nil {
		return result, err
	}
	if revision != write.RevisionID || credential != write.CredentialID || !slices.Equal(origins, write.OriginNodeIDs) || len(events) != len(write.Scopes) {
		return result, &app.Error{Status: 409, Code: "REVISION_CHANGED", Message: "Peer changed during activation; reload and verify again"}
	}
	if enabled || revoked || !verified {
		return result, &app.Error{Status: 409, Code: "PEER_NOT_ACTIVATABLE", Message: "Only a paused, verified, unrevoked peer can be activated"}
	}
	var incoming bool
	if err := tx.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM log_service_peer_inbound_credentials WHERE peer_node_id=$1 AND revoked_at IS NULL AND (expires_at IS NULL OR expires_at>clock_timestamp()))", write.PeerID).Scan(&incoming); err != nil {
		return result, err
	}
	if !incoming {
		return result, &app.Error{Status: 409, Code: "CREDENTIALS_REQUIRED", Message: "Issue a current incoming credential before activation"}
	}
	scopes, _ := json.Marshal(write.Scopes)
	if result.RouteRevisionID, err = activateRevision(ctx, tx, "log_service_peer_routes", write.PeerID, scopes,
		"credential_revision_id=$3", "credential_revision_id", write.CredentialID); err != nil {
		return result, err
	}
	if result.GrantRevisionID, err = activateRevision(ctx, tx, "log_service_peer_inbound_grants", write.PeerID, scopes,
		"origin_node_ids=$3::text[]", "origin_node_ids", write.OriginNodeIDs); err != nil {
		return result, err
	}
	if write.CloudSubscription {
		generation, err := activateSubscription(ctx, tx, write.PeerID, scopes)
		if err != nil {
			return result, err
		}
		result.SubscriptionGeneration = &generation
	}
	if write.PullSubscriptionID != "" {
		id, err := activatePull(ctx, tx, write, endpoint, result.GrantRevisionID, scopes)
		if err != nil {
			return result, err
		}
		result.PullID = &id
	}
	if _, err := tx.Exec(ctx, "UPDATE log_service_peers SET enabled=true WHERE node_id=$1", write.PeerID); err != nil {
		return result, err
	}
	if err := auditPeerConfig(ctx, tx, write.ActorID, "peer_activated", write.RevisionID); err != nil {
		return result, err
	}
	return result, tx.Commit(ctx)
}

// activateRevision reuses the enabled revision with identical scopes and binding column or replaces it.
func activateRevision(ctx context.Context, tx pgx.Tx, table, peer string, scopes []byte, match, column string, value any) (string, error) {
	name := pgx.Identifier{table}.Sanitize()
	var id string
	err := tx.QueryRow(ctx, "SELECT id FROM "+name+" WHERE peer_node_id=$1 AND enabled AND revoked_at IS NULL AND scopes=$2::jsonb AND "+match, peer, string(scopes), value).Scan(&id)
	if err == nil {
		return id, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return "", err
	}
	if _, err := tx.Exec(ctx, "UPDATE "+name+" SET enabled=false WHERE peer_node_id=$1 AND enabled", peer); err != nil {
		return "", err
	}
	id = integrations.NewID()
	_, err = tx.Exec(ctx, "INSERT INTO "+name+"(id,peer_node_id,revision_number,scopes,"+pgx.Identifier{column}.Sanitize()+",enabled) SELECT $1,$2,coalesce(max(revision_number),0)+1,$3::jsonb,$4,true FROM "+name+" WHERE peer_node_id=$2", id, peer, string(scopes), value)
	return id, err
}

// activateSubscription keeps an enabled generation with identical scopes, or revokes it and installs the
// next generation that requires a snapshot baseline before the subscriber can read the feed.
func activateSubscription(ctx context.Context, tx pgx.Tx, peer string, scopes []byte) (uint64, error) {
	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended(current_database()||current_schema()||':cloud-publication',0))"); err != nil {
		return 0, err
	}
	var generation uint64
	var same bool
	err := tx.QueryRow(ctx, "SELECT generation,scopes=$2::jsonb FROM log_service_peer_subscriptions WHERE id=$1 AND revoked_at IS NULL ORDER BY generation DESC LIMIT 1", peer, string(scopes)).Scan(&generation, &same)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return 0, err
	}
	if err == nil && same {
		_, err = tx.Exec(ctx, "UPDATE log_service_peer_subscriptions SET enabled=true WHERE id=$1 AND generation=$2", peer, generation)
		return generation, err
	}
	var active int
	if err := tx.QueryRow(ctx, "SELECT count(*) FROM log_service_peer_subscriptions WHERE revoked_at IS NULL AND id<>$1", peer).Scan(&active); err != nil {
		return 0, err
	}
	if active >= 255 {
		return 0, &app.Error{Status: 409, Code: "SUBSCRIPTION_CAPACITY", Message: "Cloud subscription capacity reached; retire unused generations"}
	}
	if _, err := tx.Exec(ctx, "UPDATE log_service_peer_subscriptions SET enabled=false,revoked_at=clock_timestamp() WHERE id=$1 AND revoked_at IS NULL", peer); err != nil {
		return 0, err
	}
	if err := tx.QueryRow(ctx, "SELECT coalesce(max(generation),0)+1 FROM log_service_peer_subscriptions WHERE id=$1", peer).Scan(&generation); err != nil {
		return 0, err
	}
	if _, err := tx.Exec(ctx, "INSERT INTO log_service_peer_subscriptions(id,generation,peer_node_id,scopes,scope_snapshot,enabled) VALUES($1,$2,$1,$3::jsonb,$3::jsonb,true)", peer, generation, string(scopes)); err != nil {
		return 0, err
	}
	_, err = tx.Exec(ctx, "INSERT INTO log_service_peer_progress(subscription_id,generation,snapshot_required) VALUES($1,$2,true)", peer, generation)
	return generation, err
}

// activatePull keeps an identical enabled pull or revokes it and freezes a new configuration snapshot that
// first downloads a baseline snapshot. Positions never carry over between configurations.
func activatePull(ctx context.Context, tx pgx.Tx, write app.ActivationWrite, endpoint, grant string, scopes []byte) (string, error) {
	var id string
	err := tx.QueryRow(ctx, `SELECT id FROM log_service_peer_pulls p WHERE peer_node_id=$1 AND revoked_at IS NULL AND subscription_id=$2 AND generation=$3
 AND scopes=$4::jsonb AND credential_revision_id=$5 AND inbound_grant_revision_id=$6 AND endpoint_snapshot=$7 AND `+pullConfigMatches,
		write.PeerID, write.PullSubscriptionID, write.PullGeneration, string(scopes), write.CredentialID, grant, endpoint).Scan(&id)
	if err == nil {
		_, err = tx.Exec(ctx, "UPDATE log_service_peer_pulls SET enabled=true WHERE id=$1", id)
		return id, err
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return "", err
	}
	if _, err := tx.Exec(ctx, "UPDATE log_service_peer_pulls SET enabled=false,revoked_at=clock_timestamp() WHERE peer_node_id=$1 AND revoked_at IS NULL", write.PeerID); err != nil {
		return "", err
	}
	var used bool
	if err := tx.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM log_service_peer_pulls WHERE peer_node_id=$1 AND subscription_id=$2 AND generation=$3)", write.PeerID, write.PullSubscriptionID, write.PullGeneration).Scan(&used); err != nil {
		return "", err
	}
	if used {
		return "", &app.Error{Status: 409, Code: "GENERATION_USED", Message: "This subscription generation was already used; ask the cloud operator for the new generation"}
	}
	id = integrations.NewID()
	_, err = tx.Exec(ctx, `INSERT INTO log_service_peer_pulls(id,peer_node_id,credential_revision_id,inbound_grant_revision_id,endpoint_snapshot,subscription_id,generation,scopes,enabled,snapshot_required,config_snapshot)
 VALUES($1,$2,$3,$4,$5,$6,$7,$8::jsonb,true,true,jsonb_build_object('peer',$2::text,'credential',$3::text,'grant',$4::text,'endpoint',$5::text,'subscription',$6::text,'generation',$7::bigint,'scopes',$8::jsonb))`,
		id, write.PeerID, write.CredentialID, grant, endpoint, write.PullSubscriptionID, write.PullGeneration, string(scopes))
	return id, err
}

var _ app.ActivationStore = (*Store)(nil)

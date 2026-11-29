package postgres

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	app "github.com/jawimanagement/log-services/internal/application/peersync"
	domain "github.com/jawimanagement/log-services/internal/domain/peersync"
)

// Authenticate resolves an incoming credential independently of outbound encrypted connection secrets.
func (s *Store) Authenticate(ctx context.Context, id string, secret []byte) (app.Principal, error) {
	var actor app.Principal
	var expected []byte
	err := s.pool.QueryRow(ctx, `SELECT c.peer_node_id,c.id,c.token_hash FROM log_service_peer_inbound_credentials c JOIN log_service_peers p ON p.node_id=c.peer_node_id WHERE c.id=$1 AND c.revoked_at IS NULL AND (c.expires_at IS NULL OR c.expires_at>clock_timestamp()) AND p.enabled AND p.revoked_at IS NULL`, id).Scan(&actor.NodeID, &actor.CredentialRevisionID, &expected)
	if errors.Is(err, pgx.ErrNoRows) {
		return actor, &app.Failure{Code: "UNAUTHENTICATED"}
	}
	if err != nil {
		return app.Principal{}, err
	}
	actual := sha256.Sum256(secret)
	if len(secret) != 32 || subtle.ConstantTimeCompare(actual[:], expected) != 1 {
		return app.Principal{}, &app.Failure{Code: "UNAUTHENTICATED"}
	}
	return actor, nil
}

// authorizeIncoming locks the live peer, credential and scope revision until acceptance commits.
// A revocation completed before these locks is observed; one started later waits for this acceptance.
func authorizeIncoming(ctx context.Context, tx pgx.Tx, actor app.Principal, group domain.Group) error {
	var raw []byte
	var origins []string
	err := tx.QueryRow(ctx, `SELECT g.scopes,g.origin_node_ids FROM log_service_peer_inbound_credentials c JOIN log_service_peers p ON p.node_id=c.peer_node_id JOIN log_service_peer_inbound_grants g ON g.peer_node_id=p.node_id WHERE c.id=$1 AND c.peer_node_id=$2 AND c.revoked_at IS NULL AND (c.expires_at IS NULL OR c.expires_at>clock_timestamp()) AND p.enabled AND p.revoked_at IS NULL AND g.enabled AND g.revoked_at IS NULL FOR SHARE OF c,p,g`, actor.CredentialRevisionID, actor.NodeID).Scan(&raw, &origins)
	if errors.Is(err, pgx.ErrNoRows) {
		return &app.Failure{Code: "FORBIDDEN"}
	}
	if err != nil {
		return err
	}
	// Evaluate expiry again after all row locks have been acquired; clock time can advance while waiting.
	var valid bool
	if err := tx.QueryRow(ctx, "SELECT expires_at IS NULL OR expires_at>clock_timestamp() FROM log_service_peer_inbound_credentials WHERE id=$1", actor.CredentialRevisionID).Scan(&valid); err != nil {
		return err
	}
	if !valid {
		return &app.Failure{Code: "FORBIDDEN"}
	}
	delegated := false
	for _, origin := range origins {
		if origin == group.OriginNodeID {
			delegated = true
		}
	}
	if !delegated {
		return &app.Failure{Code: "FORBIDDEN"}
	}
	var scopes []domain.Scope
	if err := json.Unmarshal(raw, &scopes); err != nil {
		return errors.New("invalid incoming authorization configuration")
	}
	for _, scope := range scopes {
		if err := scope.Validate(); err != nil {
			return errors.New("invalid incoming authorization scope")
		}
	}
	for _, change := range group.Changes {
		allowed := false
		for _, scope := range scopes {
			if scope.Allows(group.EventID, change.Arena) {
				allowed = true
			}
		}
		if !allowed {
			return &app.Failure{Code: "FORBIDDEN"}
		}
	}
	return nil
}

// Accept commits received content and blocked forwarding obligations before returning its acknowledgment.
// Duplicate retries recheck live authorization and return stored state without resampling destinations.
func (s *Store) Accept(ctx context.Context, actor app.Principal, group domain.Group) (domain.Acknowledgment, error) {
	var ack domain.Acknowledgment
	if err := app.ValidateIncoming(group); err != nil {
		return ack, err
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return ack, err
	}
	defer rollback(tx)
	if _, err := tx.Exec(ctx, "SET LOCAL lock_timeout='3s'"); err != nil {
		return ack, err
	}
	var enabled bool
	if err := tx.QueryRow(ctx, "SELECT enabled FROM log_service_control WHERE singleton FOR SHARE").Scan(&enabled); err != nil {
		return ack, err
	}
	if !enabled {
		return ack, &app.Failure{Code: "RECEIVER_PAUSED"}
	}
	if err := authorizeIncoming(ctx, tx, actor, group); err != nil {
		return ack, err
	}
	ack, err = acceptPeerGroup(ctx, tx, actor, group, "")
	if err != nil {
		return ack, err
	}
	if err := tx.Commit(ctx); err != nil {
		return domain.Acknowledgment{}, err
	}
	return ack, nil
}

// acceptPeerGroup freezes one validated group's inbox membership inside its caller's transaction.
// Authentication/delegation belong to that caller, enabling atomic whole-page reception.
func acceptPeerGroup(ctx context.Context, tx pgx.Tx, actor app.Principal, group domain.Group, pullID string) (domain.Acknowledgment, error) {
	var ack domain.Acknowledgment
	content, err := group.CanonicalBytes()
	if err != nil {
		return ack, &app.Failure{Code: "INVALID_GROUP"}
	}
	var localNode string
	if err := tx.QueryRow(ctx, "SELECT id FROM log_service_peer_nodes WHERE is_local").Scan(&localNode); err != nil {
		return ack, errors.New("peer receiver requires a configured local node")
	}
	localOrigin := localNode == group.OriginNodeID
	var existingDigest string
	var state domain.ApplicationState
	err = tx.QueryRow(ctx, `SELECT g.digest,a.state FROM log_service_peer_groups g JOIN log_service_peer_applications a USING(origin_node_id,group_id) WHERE g.origin_node_id=$1 AND g.group_id=$2`, group.OriginNodeID, group.ID).Scan(&existingDigest, &state)
	if err == nil {
		if existingDigest != group.Digest {
			return ack, &app.Failure{Code: "IDENTITY_CONFLICT"}
		}
		ack = domain.Acknowledgment{OriginNodeID: group.OriginNodeID, GroupID: group.ID, Digest: group.Digest, State: state}
		// Internal diagnostics are not trusted response strings; expose only the safe state.
		return ack, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return ack, err
	}
	if localOrigin {
		return ack, &app.Failure{Code: "FORBIDDEN"}
	}
	// ON CONFLICT serializes concurrent same-ID retries. Other identity collisions are protocol conflicts.
	result, err := tx.Exec(ctx, `INSERT INTO log_service_peer_groups(origin_node_id,group_id,event_id,origin_transaction_id,origin_sequence,protocol_version,payload_version,digest,canonical_content,received_from_node_id,accepted_credential_revision_id,accepted_grant_revision_id,accepted_pull_id) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,nullif($11,''),CASE WHEN $11='' THEN NULL ELSE (SELECT id FROM log_service_peer_inbound_grants WHERE peer_node_id=$10 AND enabled AND revoked_at IS NULL) END,nullif($12,'')) ON CONFLICT(origin_node_id,group_id) DO NOTHING`, group.OriginNodeID, group.ID, group.EventID, group.OriginTransactionID, group.Sequence, group.ProtocolVersion, group.PayloadVersion, group.Digest, content, actor.NodeID, actor.CredentialRevisionID, pullID)
	if err != nil {
		var pg *pgconn.PgError
		if errors.As(err, &pg) && pg.Code == "23505" {
			return ack, &app.Failure{Code: "IDENTITY_CONFLICT"}
		}
		return ack, err
	}
	if result.RowsAffected() == 0 {
		if err := tx.QueryRow(ctx, `SELECT g.digest,a.state FROM log_service_peer_groups g JOIN log_service_peer_applications a USING(origin_node_id,group_id) WHERE g.origin_node_id=$1 AND g.group_id=$2`, group.OriginNodeID, group.ID).Scan(&existingDigest, &state); err != nil {
			return ack, err
		}
		if existingDigest != group.Digest {
			return ack, &app.Failure{Code: "IDENTITY_CONFLICT"}
		}
	} else {
		if _, err := tx.Exec(ctx, "INSERT INTO log_service_peer_applications(origin_node_id,group_id) VALUES($1,$2)", group.OriginNodeID, group.ID); err != nil {
			return ack, err
		}
		if err := freezePeerRoutes(ctx, tx, group, []string{group.OriginNodeID, actor.NodeID}, domain.ForwardBlocked); err != nil {
			return ack, err
		}
		state = domain.Received
	}
	return domain.Acknowledgment{OriginNodeID: group.OriginNodeID, GroupID: group.ID, Digest: group.Digest, State: state}, nil
}

var _ app.Authentication = (*Store)(nil)
var _ app.Acceptance = (*Store)(nil)

// PeerReceiverReady refuses to expose a receiver without one explicit stable local node identity.
func (s *Store) PeerReceiverReady(ctx context.Context) error {
	var node domain.Node
	if err := s.pool.QueryRow(ctx, "SELECT id,name,capabilities FROM log_service_peer_nodes WHERE is_local").Scan(&node.ID, &node.Name, &node.Capabilities); err != nil {
		return errors.New("configure a local peer node before enabling its listener")
	}
	return node.Validate()
}

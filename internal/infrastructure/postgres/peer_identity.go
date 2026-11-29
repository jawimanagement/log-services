package postgres

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"github.com/jackc/pgx/v5"
	configapp "github.com/jawimanagement/log-services/internal/application/peerconfig"
	app "github.com/jawimanagement/log-services/internal/application/peersync"
)

// AuthenticateProbe admits only the identity handshake for a configured disabled peer; business authorization is unchanged.
func (s *Store) AuthenticateProbe(ctx context.Context, id string, secret []byte) (app.Principal, error) {
	var actor app.Principal
	var hash []byte
	err := s.pool.QueryRow(ctx, `SELECT c.peer_node_id,c.id,c.token_hash FROM log_service_peer_inbound_credentials c JOIN log_service_peers p ON p.node_id=c.peer_node_id
 WHERE c.id=$1 AND c.revoked_at IS NULL AND p.revoked_at IS NULL AND(c.expires_at IS NULL OR c.expires_at>clock_timestamp())`, id).Scan(&actor.NodeID, &actor.CredentialRevisionID, &hash)
	if errors.Is(err, pgx.ErrNoRows) {
		return actor, &app.Failure{Code: "UNAUTHENTICATED"}
	}
	if err != nil {
		return actor, err
	}
	actual := sha256.Sum256(secret)
	if len(secret) != 32 || subtle.ConstantTimeCompare(actual[:], hash) != 1 {
		return app.Principal{}, &app.Failure{Code: "UNAUTHENTICATED"}
	}
	return actor, nil
}

// Identity returns minimal local metadata only after rechecking the probe credential's current validity.
func (s *Store) Identity(ctx context.Context, actor app.Principal) (configapp.Identity, error) {
	var result configapp.Identity
	var raw []byte
	err := s.pool.QueryRow(ctx, `SELECT n.id,n.name,to_jsonb(n.capabilities) FROM log_service_peer_nodes n
 WHERE n.is_local AND EXISTS(SELECT 1 FROM log_service_peer_inbound_credentials c JOIN log_service_peers p ON p.node_id=c.peer_node_id WHERE c.id=$1 AND c.peer_node_id=$2 AND c.revoked_at IS NULL AND p.revoked_at IS NULL AND(c.expires_at IS NULL OR c.expires_at>clock_timestamp()))`, actor.CredentialRevisionID, actor.NodeID).Scan(&result.Node.ID, &result.Node.Name, &raw)
	if errors.Is(err, pgx.ErrNoRows) {
		return result, &app.Failure{Code: "UNAUTHENTICATED"}
	}
	if err != nil {
		return result, err
	}
	if err := json.Unmarshal(raw, &result.Node.Capabilities); err != nil {
		return result, err
	}
	result.ProtocolVersion = 1
	return result, nil
}

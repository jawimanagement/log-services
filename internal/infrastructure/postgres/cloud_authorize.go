package postgres

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5"
	app "github.com/jawimanagement/log-services/internal/application/peersync"
	domain "github.com/jawimanagement/log-services/internal/domain/peersync"
)

// authorizedSubscription retains live credential, grant and generation locks only during one short database operation.
type authorizedSubscription struct {
	scopes                 []domain.Scope
	origins                []string
	next, retained, issued uint64
	snapshotRequired       bool
}

// authorizeSubscription checks current complete-event access without silently replacing a stale generation.
func (s *Store) authorizeSubscription(ctx context.Context, tx pgx.Tx, actor app.Principal, cursor domain.Cursor) (authorizedSubscription, error) {
	var result authorizedSubscription
	if !s.CloudFeedEnabled {
		return result, &app.Failure{Code: "FORBIDDEN"}
	}
	var scopeRaw, grantRaw []byte
	var unchanged, enabled bool
	err := tx.QueryRow(ctx, `SELECT sub.scopes,permission.scopes,permission.origin_node_ids,sub.scopes=coalesce(sub.scope_snapshot,'null'::jsonb),
 sub.enabled AND sub.revoked_at IS NULL,sub.next_position,sub.retained_from,sub.issued_position,progress.snapshot_required
 FROM log_service_peer_subscriptions sub JOIN log_service_peer_progress progress ON progress.subscription_id=sub.id AND progress.generation=sub.generation
 JOIN log_service_peers peer ON peer.node_id=sub.peer_node_id
 JOIN log_service_peer_nodes node ON node.id=peer.node_id
 JOIN log_service_peer_inbound_credentials credential ON credential.peer_node_id=peer.node_id
 JOIN log_service_peer_inbound_grants permission ON permission.peer_node_id=peer.node_id
 WHERE sub.id=$1 AND sub.generation=$2 AND peer.node_id=$3 AND credential.id=$4 AND peer.enabled AND peer.revoked_at IS NULL
 AND credential.revoked_at IS NULL AND (credential.expires_at IS NULL OR credential.expires_at>clock_timestamp())
 AND permission.enabled AND permission.revoked_at IS NULL AND 'centralized'=ANY(node.capabilities)
 FOR UPDATE OF sub FOR SHARE OF peer,credential,permission,progress`, cursor.SubscriptionID, cursor.Generation, actor.NodeID, actor.CredentialRevisionID).
		Scan(&scopeRaw, &grantRaw, &result.origins, &unchanged, &enabled, &result.next, &result.retained, &result.issued, &result.snapshotRequired)
	if errors.Is(err, pgx.ErrNoRows) {
		return result, &app.Failure{Code: "FORBIDDEN"}
	}
	if err != nil {
		return result, err
	}
	var valid bool
	if err := tx.QueryRow(ctx, "SELECT expires_at IS NULL OR expires_at>clock_timestamp() FROM log_service_peer_inbound_credentials WHERE id=$1", actor.CredentialRevisionID).Scan(&valid); err != nil {
		return result, err
	}
	if !valid || !enabled {
		return result, &app.Failure{Code: "FORBIDDEN"}
	}
	if !unchanged {
		return result, &app.Failure{Code: "SUBSCRIPTION_CHANGED"}
	}
	var grantScopes []domain.Scope
	if json.Unmarshal(scopeRaw, &result.scopes) != nil || json.Unmarshal(grantRaw, &grantScopes) != nil || domain.ValidateEventScopes(result.scopes) != nil || domain.ValidateEventScopes(grantScopes) != nil {
		return result, &app.Failure{Code: "SUBSCRIPTION_CHANGED"}
	}
	for _, scope := range result.scopes {
		if !domain.AllowsEvent(grantScopes, scope.EventID) {
			return result, &app.Failure{Code: "FORBIDDEN"}
		}
	}
	return result, nil
}

// allowsOrigin requires explicit relay delegation; event subscriptions never imply wildcard origin trust.
func allowsOrigin(origins []string, origin string) bool {
	for _, allowed := range origins {
		if allowed == origin {
			return true
		}
	}
	return false
}

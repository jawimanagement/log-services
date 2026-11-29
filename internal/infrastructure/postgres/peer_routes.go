package postgres

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jawimanagement/log-services/internal/application/integrations"
	domain "github.com/jawimanagement/log-services/internal/domain/peersync"
)

// freezePeerRoutes captures complete authorized route membership within the caller's inbox transaction.
// Local origin, immediate sender and this installation never receive a redundant loop obligation.
func freezePeerRoutes(ctx context.Context, tx pgx.Tx, group domain.Group, excluded []string, initialState domain.ForwardState) error {
	rows, err := tx.Query(ctx, `SELECT r.id,r.peer_node_id,r.scopes,p.endpoint,r.credential_revision_id FROM log_service_peer_routes r JOIN log_service_peers p ON p.node_id=r.peer_node_id JOIN log_service_peer_credentials c ON c.id=r.credential_revision_id AND c.peer_node_id=r.peer_node_id WHERE r.enabled AND r.revoked_at IS NULL AND p.enabled AND p.revoked_at IS NULL AND c.revoked_at IS NULL AND p.node_id<>ALL($1::text[]) AND NOT EXISTS(SELECT 1 FROM log_service_peer_nodes local WHERE local.id=p.node_id AND local.is_local) ORDER BY p.node_id FOR SHARE OF r,p,c`, excluded)
	if err != nil {
		return err
	}
	type route struct {
		id, peer, endpoint, credential string
		scopes                         []domain.Scope
	}
	routes := []route{}
	for rows.Next() {
		var r route
		var raw []byte
		if err := rows.Scan(&r.id, &r.peer, &raw, &r.endpoint, &r.credential); err != nil {
			rows.Close()
			return err
		}
		if err := json.Unmarshal(raw, &r.scopes); err != nil {
			rows.Close()
			return err
		}
		routes = append(routes, r)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	for _, r := range routes {
		for _, scope := range r.scopes {
			if err := scope.Validate(); err != nil {
				return errors.New("configured peer route has invalid scopes")
			}
		}
		eligible := true
		for _, change := range group.Changes {
			allowed := false
			for _, scope := range r.scopes {
				if scope.Allows(group.EventID, change.Arena) {
					allowed = true
				}
			}
			if !allowed {
				eligible = false
			}
		}
		if !eligible {
			continue
		}
		if _, err := tx.Exec(ctx, `INSERT INTO log_service_peer_forwarding(id,origin_node_id,group_id,peer_node_id,route_revision_id,state,endpoint_snapshot,credential_revision_id) VALUES($1,$2,$3,$4,$5,$6,$7,$8)`, integrations.NewID(), group.OriginNodeID, group.ID, r.peer, r.id, initialState, r.endpoint, r.credential); err != nil {
			return err
		}
	}
	return nil
}

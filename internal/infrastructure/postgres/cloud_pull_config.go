package postgres

import (
	"context"
	"encoding/json"
	"errors"

	app "github.com/jawimanagement/log-services/internal/application/peersync"
	domain "github.com/jawimanagement/log-services/internal/domain/peersync"
)

// ProvisionPull freezes an explicitly configured complete-event cloud connection for future management tooling.
// Only zero-position genesis/baseline fixtures are supported until the Step 8 snapshot workflow exists.
func (s *Store) ProvisionPull(ctx context.Context, input app.PullConfiguration, baselineReady bool) error {
	if domain.ValidateEventScopes(input.Scopes) != nil {
		return errors.New("pull requires explicit complete-event scopes")
	}
	for _, cursor := range []domain.Cursor{{SubscriptionID: input.ID, Generation: 1, Position: "0"}, {SubscriptionID: input.SubscriptionID, Generation: input.Generation, Position: "0"}} {
		if _, err := cursor.PositionValue(); err != nil {
			return err
		}
	}
	var endpoint string
	err := s.pool.QueryRow(ctx, `SELECT p.endpoint FROM log_service_peers p
 JOIN log_service_peer_credentials c ON c.peer_node_id=p.node_id
 JOIN log_service_peer_inbound_grants permission ON permission.peer_node_id=p.node_id
 WHERE p.node_id=$1 AND c.id=$2 AND permission.id=$3`, input.PeerNodeID, input.CredentialRevisionID, input.InboundGrantRevisionID).Scan(&endpoint)
	if err != nil {
		return err
	}
	raw, _ := json.Marshal(input.Scopes)
	_, err = s.pool.Exec(ctx, `INSERT INTO log_service_peer_pulls(id,peer_node_id,credential_revision_id,inbound_grant_revision_id,endpoint_snapshot,subscription_id,generation,scopes,enabled,snapshot_required,config_snapshot)
 VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,jsonb_build_object('peer',$2::text,'credential',$3::text,'grant',$4::text,'endpoint',$5::text,'subscription',$6::text,'generation',$7::bigint,'scopes',$8::jsonb))`, input.ID, input.PeerNodeID, input.CredentialRevisionID, input.InboundGrantRevisionID, endpoint, input.SubscriptionID, input.Generation, string(raw), input.Enabled, !baselineReady)
	return err
}

// pullConfigMatches is used by receipt and network adapters before admitting work from an old configuration snapshot.
const pullConfigMatches = `p.config_snapshot=jsonb_build_object('peer',p.peer_node_id,'credential',p.credential_revision_id,'grant',p.inbound_grant_revision_id,'endpoint',p.endpoint_snapshot,'subscription',p.subscription_id,'generation',p.generation,'scopes',p.scopes)`

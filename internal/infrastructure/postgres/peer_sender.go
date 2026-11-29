package postgres

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5"
	app "github.com/jawimanagement/log-services/internal/application/peersync"
	domain "github.com/jawimanagement/log-services/internal/domain/peersync"
)

// PeerSecrets decrypts only peer tokens; database-password envelopes are a different cryptographic purpose.
type PeerSecrets interface {
	DecryptPeerCredential([]byte, string) (string, error)
}

// PeerSender retains current route authorization locks during one bounded request to fence concurrent revocation.
type PeerSender struct {
	Store     *Store
	Secrets   PeerSecrets
	Transport app.PeerTransport
}

// Send rechecks global pause, route/credential revocation and complete scopes immediately before transmission.
func (s PeerSender) Send(ctx context.Context, route domain.RouteRevision, group domain.Group) (domain.Acknowledgment, error) {
	return s.exchange(ctx, route, group, false)
}

// Inspect reads remote application progress without repeating scoring effects or changing delivery acceptance.
func (s PeerSender) Inspect(ctx context.Context, route domain.RouteRevision, group domain.Group) (domain.Acknowledgment, error) {
	return s.exchange(ctx, route, group, true)
}

// exchange uses the frozen endpoint/credential and refuses silent retargeting of an existing obligation.
func (s PeerSender) exchange(ctx context.Context, route domain.RouteRevision, group domain.Group, poll bool) (domain.Acknowledgment, error) {
	var ack domain.Acknowledgment
	if err := app.ValidateIncoming(group); err != nil {
		return ack, &app.DeliveryFailure{Code: "INVALID_STORED_GROUP", Attention: true}
	}
	tx, err := s.Store.pool.Begin(ctx)
	if err != nil {
		return ack, err
	}
	defer rollback(tx)
	if _, err := tx.Exec(ctx, "SET LOCAL lock_timeout='2s'"); err != nil {
		return ack, err
	}
	var enabled bool
	if err := tx.QueryRow(ctx, "SELECT enabled FROM log_service_control WHERE singleton").Scan(&enabled); err != nil {
		return ack, err
	}
	if !enabled {
		return ack, &app.DeliveryFailure{Code: "PROCESSING_PAUSED", Waiting: true}
	}
	var active, revoked, cloud bool
	var scopes, ciphertext []byte
	var endpoint, currentEndpoint, credential, frozenCredential, digest string
	err = tx.QueryRow(ctx, `SELECT r.enabled AND p.enabled,
 r.revoked_at IS NOT NULL OR p.revoked_at IS NOT NULL OR c.revoked_at IS NOT NULL,
 r.scopes,c.secret_ciphertext,coalesce(f.endpoint_snapshot,''),p.endpoint,c.id,coalesce(f.credential_revision_id,''),g.digest,'cloud'=ANY(node.capabilities)
 FROM log_service_peer_forwarding f JOIN log_service_peer_groups g USING(origin_node_id,group_id)
 JOIN log_service_peer_applications a USING(origin_node_id,group_id)
 JOIN log_service_peer_routes r ON r.id=f.route_revision_id AND r.peer_node_id=f.peer_node_id
 JOIN log_service_peers p ON p.node_id=r.peer_node_id
 JOIN log_service_peer_nodes node ON node.id=p.node_id
 JOIN log_service_peer_credentials c ON c.id=r.credential_revision_id AND c.peer_node_id=p.node_id
 WHERE f.origin_node_id=$1 AND f.group_id=$2 AND f.peer_node_id=$3 AND r.id=$4
 AND a.state='applied' AND f.claim_id IS NOT NULL AND f.lease_expires_at>clock_timestamp()
 AND (($5 AND f.state='delivered') OR (NOT $5 AND f.state='sending'))
 FOR SHARE OF r,p,c`, group.OriginNodeID, group.ID, route.PeerNodeID, route.ID, poll).Scan(&active, &revoked, &scopes, &ciphertext, &endpoint, &currentEndpoint, &credential, &frozenCredential, &digest, &cloud)
	if errors.Is(err, pgx.ErrNoRows) || revoked {
		return ack, &app.DeliveryFailure{Code: "ROUTE_REVOKED", Revoked: true}
	}
	if err != nil {
		return ack, err
	}
	if !active {
		return ack, &app.DeliveryFailure{Code: "ROUTE_DISABLED", Waiting: true}
	}
	if digest != group.Digest || endpoint == "" || endpoint != currentEndpoint || frozenCredential != credential {
		return ack, &app.DeliveryFailure{Code: "ROUTE_REVISION_CHANGED", Attention: true}
	}
	var allowed []domain.Scope
	if err := json.Unmarshal(scopes, &allowed); err != nil || len(allowed) == 0 {
		return ack, &app.DeliveryFailure{Code: "INVALID_ROUTE_SCOPE", Attention: true}
	}
	matched := false
	for _, scope := range allowed {
		if scope.Validate() != nil {
			return ack, &app.DeliveryFailure{Code: "INVALID_ROUTE_SCOPE", Attention: true}
		}
		if !scope.AllArenas {
			return ack, &app.DeliveryFailure{Code: "FILTERED_STREAM_UNSUPPORTED", Attention: true}
		}
		if scope.EventID == group.EventID {
			matched = true
		}
	}
	if !matched {
		return ack, &app.DeliveryFailure{Code: "ROUTE_SCOPE_CHANGED", Attention: true}
	}
	secret, err := s.Secrets.DecryptPeerCredential(ciphertext, credential)
	if err != nil {
		return ack, &app.DeliveryFailure{Code: "CREDENTIAL_UNAVAILABLE", Attention: true}
	}
	ack, err = s.Transport.Exchange(ctx, app.Connection{Endpoint: endpoint, Credential: secret, RequireTLS: cloud}, group, poll)
	if err != nil {
		return ack, err
	}
	if err := tx.Commit(ctx); err != nil {
		return domain.Acknowledgment{}, err // Remote acceptance is uncertain locally; exact replay resolves it.
	}
	return ack, nil
}

var _ app.ForwardDelivery = PeerSender{}

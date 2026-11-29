package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	app "github.com/jawimanagement/log-services/internal/application/peersync"
	domain "github.com/jawimanagement/log-services/internal/domain/peersync"
)

// CloudRemote protects live connection authorization independently of feed reception/application commits.
type CloudRemote struct {
	Store     *Store
	Secrets   PeerSecrets
	Transport app.PullTransport
}

// connection rechecks revocation and the frozen endpoint without locking the changing local progress row during long polling.
func (r CloudRemote) connection(ctx context.Context, claim app.PullClaim, run func(app.Connection) error) error {
	tx, err := r.Store.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer rollback(tx)
	if _, err := tx.Exec(ctx, "SET LOCAL lock_timeout='2s'"); err != nil {
		return err
	}
	var active, unchanged, revoked bool
	var endpoint, currentEndpoint, credential string
	var ciphertext []byte
	err = tx.QueryRow(ctx, `SELECT p.enabled AND peer.enabled,`+pullConfigMatches+`,
 p.revoked_at IS NOT NULL OR peer.revoked_at IS NOT NULL OR c.revoked_at IS NOT NULL,
 p.endpoint_snapshot,peer.endpoint,c.id,c.secret_ciphertext FROM log_service_peer_pulls p
 JOIN log_service_peers peer ON peer.node_id=p.peer_node_id
 JOIN log_service_peer_credentials c ON c.peer_node_id=p.peer_node_id AND c.id=p.credential_revision_id
 WHERE p.id=$1 AND p.claim_id=$2 AND p.lease_expires_at>clock_timestamp() AND p.peer_node_id=$3
 AND p.subscription_id=$4 AND p.generation=$5 FOR SHARE OF peer,c`, claim.PullID, claim.ID, claim.PeerNodeID, claim.Receipt.Received.SubscriptionID, claim.Receipt.Received.Generation).Scan(&active, &unchanged, &revoked, &endpoint, &currentEndpoint, &credential, &ciphertext)
	if errors.Is(err, pgx.ErrNoRows) || revoked {
		return &app.DeliveryFailure{Code: "PULL_AUTHORIZATION_REVOKED", Attention: true}
	}
	if err != nil {
		return err
	}
	if !active {
		return &app.DeliveryFailure{Code: "PULL_DISABLED", Waiting: true}
	}
	if !unchanged || endpoint != currentEndpoint {
		return &app.DeliveryFailure{Code: "PULL_CONFIGURATION_CHANGED", Attention: true}
	}
	var enabled bool
	if err := tx.QueryRow(ctx, "SELECT enabled FROM log_service_control WHERE singleton").Scan(&enabled); err != nil {
		return err
	}
	if !enabled {
		return &app.DeliveryFailure{Code: "PROCESSING_PAUSED", Waiting: true}
	}
	secret, err := r.Secrets.DecryptPeerCredential(ciphertext, credential)
	if err != nil {
		return &app.DeliveryFailure{Code: "CREDENTIAL_UNAVAILABLE", Attention: true}
	}
	if err := run(app.Connection{Endpoint: endpoint, Credential: secret}); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// Fetch performs one bounded outbound long poll; no inbound connection to the centralized node is needed.
func (r CloudRemote) Fetch(ctx context.Context, claim app.PullClaim) (domain.FeedPage, error) {
	var page domain.FeedPage
	err := r.connection(ctx, claim, func(target app.Connection) error {
		var err error
		page, err = r.Transport.ReadFeed(ctx, target, claim.Receipt.Received)
		return err
	})
	return page, err
}

// Acknowledge confirms only locally durable reception/application positions, with exact replay after a lost response.
func (r CloudRemote) Acknowledge(ctx context.Context, claim app.PullClaim) (domain.FeedReceipt, error) {
	var receipt domain.FeedReceipt
	err := r.connection(ctx, claim, func(target app.Connection) error {
		var err error
		receipt, err = r.Transport.AcknowledgeFeed(ctx, target, claim.Receipt)
		return err
	})
	return receipt, err
}

var _ app.PullRemote = CloudRemote{}

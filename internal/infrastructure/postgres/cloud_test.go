package postgres

import (
	"context"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/jawimanagement/log-services/internal/application/integrations"
	app "github.com/jawimanagement/log-services/internal/application/peersync"
	domain "github.com/jawimanagement/log-services/internal/domain/peersync"
	"github.com/jawimanagement/log-services/internal/infrastructure/peerclient"
	"github.com/jawimanagement/log-services/internal/presentation/peerhttp"
)

// enableTestCloud changes only the isolated fixture's role/listener; no deployment or environment is modified.
func enableTestCloud(t *testing.T, node *lanNode, ctx context.Context) {
	t.Helper()
	if _, err := node.ledger.pool.Exec(ctx, "UPDATE log_service_peer_nodes SET capabilities=ARRAY['cloud'] WHERE is_local"); err != nil {
		t.Fatal(err)
	}
	node.ledger.CloudFeedEnabled = true
	if err := node.ledger.CloudReady(ctx); err != nil {
		t.Fatal(err)
	}
	node.server.Close()
	node.server = httptest.NewServer(peerhttp.Handler(node.ledger, app.Receiver{Store: node.ledger}, node.ledger))
	t.Cleanup(node.server.Close)
}

// cloudPull provisions an explicit fixture generation/baseline and uses the actual protected HTTP adapter.
func cloudPull(t *testing.T, central, cloud lanNode, ctx context.Context) app.Puller {
	t.Helper()
	subscription := domain.Subscription{ID: central.id, PeerNodeID: central.id, Generation: 1, Scopes: []domain.Scope{{EventID: peerEvent, AllArenas: true}}, Enabled: true}
	if err := cloud.ledger.ProvisionSubscription(ctx, subscription, true); err != nil {
		t.Fatal(err)
	}
	if _, err := central.ledger.pool.Exec(ctx, "UPDATE log_service_peers SET endpoint=$1 WHERE node_id=$2", cloud.server.URL, cloud.id); err != nil {
		t.Fatal(err)
	}
	if _, err := central.ledger.pool.Exec(ctx, "UPDATE log_service_peer_nodes SET capabilities=ARRAY['cloud'] WHERE id=$1", cloud.id); err != nil {
		t.Fatal(err)
	}
	config := app.PullConfiguration{ID: integrations.NewID(), PeerNodeID: cloud.id, CredentialRevisionID: cloud.id, InboundGrantRevisionID: cloud.id, SubscriptionID: central.id, Generation: 1, Scopes: subscription.Scopes, Enabled: true}
	if err := central.ledger.ProvisionPull(ctx, config, true); err != nil {
		t.Fatal(err)
	}
	client := peerclient.New(true)
	t.Cleanup(client.Close)
	return app.Puller{Ledger: central.ledger, Remote: CloudRemote{Store: central.ledger, Secrets: peerVault(t), Transport: client}, Worker: "cloud-fixture"}
}

// assertCloudPositions distinguishes local reception/application from the cloud's last durable subscriber receipt.
func assertCloudPositions(t *testing.T, central, cloud lanNode, ctx context.Context, received, applied, remoteReceived, remoteApplied int) {
	t.Helper()
	var r, a, rr, ra int
	if err := central.ledger.pool.QueryRow(ctx, "SELECT received_position,applied_position FROM log_service_peer_pulls").Scan(&r, &a); err != nil {
		t.Fatal(err)
	}
	if err := cloud.ledger.pool.QueryRow(ctx, "SELECT received_position,applied_position FROM log_service_peer_progress WHERE subscription_id=$1", central.id).Scan(&rr, &ra); err != nil {
		t.Fatal(err)
	}
	if r != received || a != applied || rr != remoteReceived || ra != remoteApplied {
		t.Fatalf("cursor mismatch local=%d/%d cloud=%d/%d; expected %d/%d %d/%d", r, a, rr, ra, received, applied, remoteReceived, remoteApplied)
	}
}

// TestCloudDisconnectedCentralizedCatchUpAndReversePlanning proves both directions with no C1-C2 route or usable endpoint.
func TestCloudDisconnectedCentralizedCatchUpAndReversePlanning(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	c1 := newLANNode(t, peerEvent)
	c2 := newLANNode(t, peerOrigin)
	cloud := newLANNode(t, destinationID)
	enableTestCloud(t, &cloud, ctx)
	for _, pair := range [][2]lanNode{{c1, cloud}, {c2, cloud}} {
		linkLAN(t, pair[0], pair[1], ctx)
	}
	pull1 := cloudPull(t, c1, cloud, ctx)
	pull2 := cloudPull(t, c2, cloud, ctx)
	for _, pair := range [][2]lanNode{{c1, c2}, {c2, c1}} {
		if _, err := pair[0].ledger.pool.Exec(ctx, "UPDATE log_service_peers SET endpoint='http://127.0.0.1:1' WHERE node_id=$1", pair[1].id); err != nil {
			t.Fatal(err)
		}
	}
	original := localLANWrite(t, c1, ctx, false)
	if err := c1.worker.Once(ctx); err != nil {
		t.Fatal(err)
	}
	var published int
	if err := cloud.ledger.pool.QueryRow(ctx, "SELECT count(*) FROM log_service_peer_feed").Scan(&published); err != nil || published != 0 {
		t.Fatal("cloud exposed a group before scoring application")
	}
	applyLAN(t, cloud, ctx)
	// C2 was offline while the upload/application committed; a new reader starts from persisted position zero.
	if err := pull2.Once(ctx); err != nil {
		t.Fatal(err)
	}
	assertCloudPositions(t, c2, cloud, ctx, 1, 0, 0, 0)
	if err := pull2.Once(ctx); err != nil {
		t.Fatal(err)
	}
	assertCloudPositions(t, c2, cloud, ctx, 1, 0, 1, 0)
	applyLAN(t, c2, ctx)
	if err := pull2.Once(ctx); err != nil {
		t.Fatal(err)
	}
	assertCloudPositions(t, c2, cloud, ctx, 1, 1, 1, 1)
	if err := pull1.Once(ctx); err != nil {
		t.Fatal(err)
	}
	if err := pull1.Once(ctx); err != nil {
		t.Fatal(err)
	}
	assertCloudPositions(t, c1, cloud, ctx, 1, 1, 1, 1)
	var digest, corner string
	if err := c2.ledger.pool.QueryRow(ctx, "SELECT digest FROM log_service_peer_groups WHERE origin_node_id=$1 AND group_id=$2", c1.id, original.ID).Scan(&digest); err != nil || digest != original.Digest {
		t.Fatal("cloud relay changed original identity/content")
	}
	if err := c2.scoring.pool.QueryRow(ctx, "SELECT red_corner FROM match_schedule WHERE id=$1", destinationID).Scan(&corner); err != nil || corner != teamA {
		t.Fatal("offline centralized node missed winner progression")
	}
	localLANWrite(t, c2, ctx, true)
	if err := c2.worker.Once(ctx); err != nil {
		t.Fatal(err)
	}
	applyLAN(t, cloud, ctx)
	if err := pull1.Once(ctx); err != nil {
		t.Fatal(err)
	}
	applyLAN(t, c1, ctx)
	if err := pull1.Once(ctx); err != nil {
		t.Fatal(err)
	}
	assertCloudPositions(t, c1, cloud, ctx, 2, 2, 2, 2)
	var number, version int
	var status string
	if err := c1.scoring.pool.QueryRow(ctx, "SELECT schedule_number,status FROM match_schedule WHERE id=$1", peerGroup).Scan(&number, &status); err != nil || number != 5 || status != "finished" {
		t.Fatal("reverse cloud planning clobbered execution")
	}
	if err := c1.scoring.pool.QueryRow(ctx, "SELECT record_version FROM log_service_peer_ownership WHERE entity_id=$1 AND ownership_scope='execution'", peerGroup).Scan(&version); err != nil || version != 1 {
		t.Fatal("cloud planning changed execution ownership version")
	}
	var origins int
	if err := cloud.scoring.pool.QueryRow(ctx, "SELECT count(*) FROM log_service_peer_local_groups").Scan(&origins); err != nil || origins != 0 {
		t.Fatal("cloud re-originated received events")
	}
}

// TestCloudPageReceptionRollbackAndCursorFence ensures a later invalid group cannot partially persist a page or advance its cursor.
func TestCloudPageReceptionRollbackAndCursorFence(t *testing.T) {
	store, ctx, _ := incomingFixture(t)
	config := app.PullConfiguration{ID: integrations.NewID(), PeerNodeID: peerEvent, CredentialRevisionID: peerEvent, InboundGrantRevisionID: "grant", SubscriptionID: inboundID, Generation: 1, Scopes: []domain.Scope{{EventID: peerEvent, AllArenas: true}}, Enabled: true}
	if _, err := store.pool.Exec(ctx, "UPDATE log_service_peer_inbound_grants SET scopes=$1", `[{"event_id":"`+peerEvent+`","all_arenas":true}]`); err != nil {
		t.Fatal(err)
	}
	if err := store.ProvisionPull(ctx, config, true); err != nil {
		t.Fatal(err)
	}
	claim, err := store.ClaimPull(ctx, "fixture")
	if err != nil || claim == nil {
		t.Fatal(err)
	}
	first := incomingGroup(t)
	second := first
	second.ID = integrations.NewID()
	second.Sequence = 2
	sealIncoming(t, &second) // Deliberately collide with the first original transaction identity.
	page := domain.FeedPage{Groups: []domain.Group{first, second}, Next: domain.Cursor{SubscriptionID: inboundID, Generation: 1, Position: "2"}}
	if err := store.ReceivePull(ctx, *claim, page); err == nil {
		t.Fatal("invalid second group committed")
	}
	var groups, membership, position int
	if err := store.pool.QueryRow(ctx, "SELECT (SELECT count(*) FROM log_service_peer_groups),(SELECT count(*) FROM log_service_peer_pull_groups),(SELECT received_position FROM log_service_peer_pulls)").Scan(&groups, &membership, &position); err != nil || groups != 0 || membership != 0 || position != 0 {
		t.Fatal("failed page left partial inbox/cursor effects")
	}
	second.OriginTransactionID = "pg:next"
	sealIncoming(t, &second)
	page.Groups[1] = second
	if err := store.ReceivePull(ctx, *claim, page); err != nil {
		t.Fatal(err)
	}
	var provenance bool
	if err := store.pool.QueryRow(ctx, "SELECT bool_and(accepted_pull_id=$1 AND accepted_credential_revision_id IS NULL) FROM log_service_peer_groups", config.ID).Scan(&provenance); err != nil || !provenance {
		t.Fatal("pulled groups lost acceptance provenance")
	}
}

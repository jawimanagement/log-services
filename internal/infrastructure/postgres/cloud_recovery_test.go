package postgres

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jawimanagement/log-services/internal/application/integrations"
	app "github.com/jawimanagement/log-services/internal/application/peersync"
	domain "github.com/jawimanagement/log-services/internal/domain/peersync"
)

// cloudStorageFixture provisions only an isolated cloud generation with a known zero-position baseline.
func cloudStorageFixture(t *testing.T) (*Store, context.Context, app.Principal, domain.Cursor) {
	t.Helper()
	store, ctx, actor := incomingFixture(t)
	if _, err := store.pool.Exec(ctx, "UPDATE log_service_peer_nodes SET capabilities=ARRAY['cloud'] WHERE is_local; UPDATE log_service_peer_inbound_grants SET scopes='[{\"event_id\":\""+peerEvent+"\",\"all_arenas\":true}]'"); err != nil {
		t.Fatal(err)
	}
	store.CloudFeedEnabled = true
	sub := domain.Subscription{ID: inboundID, PeerNodeID: peerEvent, Generation: 1, Scopes: []domain.Scope{{EventID: peerEvent, AllArenas: true}}, Enabled: true}
	if err := store.ProvisionSubscription(ctx, sub, true); err != nil {
		t.Fatal(err)
	}
	return store, ctx, actor, domain.Cursor{SubscriptionID: sub.ID, Generation: 1, Position: "0"}
}

// queueCloudGroup records a structurally valid original stream entry for publication/storage tests.
func queueCloudGroup(t *testing.T, store *Store, ctx context.Context, actor app.Principal, sequence uint64) domain.Group {
	t.Helper()
	g := incomingGroup(t)
	if sequence > 1 {
		g.ID = integrations.NewID()
		g.Sequence = sequence
		g.OriginTransactionID = "pg:next:" + g.ID
		g.Changes = append([]domain.Change(nil), g.Changes...)
		g.Changes[0].Version.Expected = sequence - 1
		g.Changes[0].Version.Result = sequence
		sealIncoming(t, &g)
	}
	if _, err := store.Accept(ctx, actor, g); err != nil {
		t.Fatal(err)
	}
	return g
}

// TestCloudPublicationRollbackDoesNotConsumePosition proves a failed publication cannot leave a visible cursor hole.
func TestCloudPublicationRollbackDoesNotConsumePosition(t *testing.T) {
	store, ctx, actor, cursor := cloudStorageFixture(t)
	g := queueCloudGroup(t, store, ctx, actor, 1)
	if _, err := store.pool.Exec(ctx, "ALTER TABLE log_service_peer_feed ADD CONSTRAINT fixture_publication_failure CHECK(position<>1)"); err != nil {
		t.Fatal(err)
	}
	receipt := domain.ApplicationReceipt{OriginNodeID: g.OriginNodeID, GroupID: g.ID, Digest: g.Digest, AppliedAt: time.Now()}
	if err := store.Complete(ctx, receipt); err == nil {
		t.Fatal("injected feed failure committed")
	}
	var next, count int
	var state string
	if err := store.pool.QueryRow(ctx, "SELECT (SELECT next_position FROM log_service_peer_subscriptions),(SELECT count(*) FROM log_service_peer_feed),(SELECT state FROM log_service_peer_applications)").Scan(&next, &count, &state); err != nil || next != 1 || count != 0 || state != "received" {
		t.Fatal("failed publication left partial completion/position")
	}
	if _, err := store.pool.Exec(ctx, "ALTER TABLE log_service_peer_feed DROP CONSTRAINT fixture_publication_failure"); err != nil {
		t.Fatal(err)
	}
	if err := store.Complete(ctx, receipt); err != nil {
		t.Fatal(err)
	}
	if err := store.Complete(ctx, receipt); err != nil {
		t.Fatal(err)
	}
	page, err := store.Read(ctx, actor, cursor, app.PageLimit{Groups: domain.MaxFeedGroups, Bytes: domain.MaxFeedBytes})
	if err != nil || len(page.Groups) != 1 || page.Next.Position != "1" {
		t.Fatalf("publication replay did not recover exact position: %v", err)
	}
}

// TestCloudPublicationCommitOrder serializes visible positions across independent publisher transactions.
func TestCloudPublicationCommitOrder(t *testing.T) {
	store, ctx, actor, cursor := cloudStorageFixture(t)
	first := queueCloudGroup(t, store, ctx, actor, 1)
	second := queueCloudGroup(t, store, ctx, actor, 2)
	if _, err := store.pool.Exec(ctx, "UPDATE log_service_peer_applications SET state='applied',applied_at=clock_timestamp()"); err != nil {
		t.Fatal(err)
	}
	one, err := pgx.ConnectConfig(ctx, store.pool.Config().ConnConfig.Copy())
	if err != nil {
		t.Fatal(err)
	}
	defer one.Close(ctx)
	two, err := pgx.ConnectConfig(ctx, store.pool.Config().ConnConfig.Copy())
	if err != nil {
		t.Fatal(err)
	}
	defer two.Close(ctx)
	tx1, err := one.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer rollback(tx1)
	if err := store.publishCloudGroup(ctx, tx1, first.OriginNodeID, first.ID); err != nil {
		t.Fatal(err)
	}
	started := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		tx2, err := two.Begin(ctx)
		if err != nil {
			done <- err
			return
		}
		defer rollback(tx2)
		close(started)
		err = store.publishCloudGroup(ctx, tx2, second.OriginNodeID, second.ID)
		if err == nil {
			err = tx2.Commit(ctx)
		}
		done <- err
	}()
	<-started
	var count int
	if err := store.pool.QueryRow(ctx, "SELECT count(*) FROM log_service_peer_feed").Scan(&count); err != nil || count != 0 {
		t.Fatal("uncommitted feed position became visible")
	}
	if err := tx1.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	page, err := store.Read(ctx, actor, cursor, app.PageLimit{Groups: domain.MaxFeedGroups, Bytes: domain.MaxFeedBytes})
	if err != nil || len(page.Groups) != 2 || page.Groups[0].ID != first.ID || page.Groups[1].ID != second.ID || page.Next.Position != "2" {
		t.Fatalf("feed advanced past a later-committing transaction: %v", err)
	}
}

// TestCloudScopeGenerationReceiptsAndSnapshotGate prevents unissued cursors, stale access and implicit historical backfill.
func TestCloudScopeGenerationReceiptsAndSnapshotGate(t *testing.T) {
	store, ctx, actor, cursor := cloudStorageFixture(t)
	g := queueCloudGroup(t, store, ctx, actor, 1)
	if err := store.Complete(ctx, domain.ApplicationReceipt{OriginNodeID: g.OriginNodeID, GroupID: g.ID, Digest: g.Digest, AppliedAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	limit := app.PageLimit{Groups: domain.MaxFeedGroups, Bytes: domain.MaxFeedBytes}
	receipt := pullReceipt(cursor.SubscriptionID, 1, 1, 0)
	if _, err := store.AcknowledgeFeed(ctx, actor, receipt); err == nil {
		t.Fatal("unissued cursor was acknowledged")
	}
	if _, err := store.Read(ctx, actor, cursor, limit); err != nil {
		t.Fatal(err)
	}
	if _, err := store.AcknowledgeFeed(ctx, actor, receipt); err != nil {
		t.Fatal(err)
	}
	if _, err := store.AcknowledgeFeed(ctx, actor, pullReceipt(cursor.SubscriptionID, 1, 0, 0)); err != nil {
		t.Fatal(err)
	}
	var received int
	if err := store.pool.QueryRow(ctx, "SELECT received_position FROM log_service_peer_progress").Scan(&received); err != nil || received != 1 {
		t.Fatal("stale receipt regressed reception")
	}
	if _, err := store.pool.Exec(ctx, "UPDATE log_service_peer_subscriptions SET scopes='[{\"event_id\":\""+peerEvent+"\",\"arenas\":[1]}]'"); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Read(ctx, actor, cursor, limit); err == nil {
		t.Fatal("in-place changed scope exposed history")
	}
	if _, err := store.pool.Exec(ctx, "UPDATE log_service_peer_subscriptions SET scopes=scope_snapshot,enabled=false,revoked_at=clock_timestamp()"); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Read(ctx, actor, cursor, limit); err == nil {
		t.Fatal("revoked generation retained access")
	}
	sub := domain.Subscription{ID: cursor.SubscriptionID, PeerNodeID: actor.NodeID, Generation: 2, Scopes: []domain.Scope{{EventID: peerEvent, AllArenas: true}}, Enabled: true}
	if err := store.ProvisionSubscription(ctx, sub, false); err != nil {
		t.Fatal(err)
	}
	newCursor := domain.Cursor{SubscriptionID: cursor.SubscriptionID, Generation: 2, Position: "0"}
	page, err := store.Read(ctx, actor, newCursor, limit)
	if err != nil || !page.SnapshotRequired || len(page.Groups) != 0 || page.Next != newCursor {
		t.Fatal("new generation bypassed explicit baseline/backfill")
	}
}

// pullRemoteProbe observes stage selection without changing the real HTTP/storage behavior.
type pullRemoteProbe struct {
	app.PullRemote
	reads, acks int
}

// Fetch counts read requests so a restart cannot silently redownload already committed reception.
func (p *pullRemoteProbe) Fetch(ctx context.Context, claim app.PullClaim) (domain.FeedPage, error) {
	p.reads++
	return p.PullRemote.Fetch(ctx, claim)
}

// Acknowledge counts repeatable receipt requests independently of page downloads.
func (p *pullRemoteProbe) Acknowledge(ctx context.Context, claim app.PullClaim) (domain.FeedReceipt, error) {
	p.acks++
	return p.PullRemote.Acknowledge(ctx, claim)
}

// TestCloudLostSubscriberAckAndRestart resumes durable reception without duplicate inbox/application effects.
func TestCloudLostSubscriberAckAndRestart(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	central := newLANNode(t, peerEvent)
	cloud := newLANNode(t, destinationID)
	enableTestCloud(t, &cloud, ctx)
	linkLAN(t, central, cloud, ctx)
	puller := cloudPull(t, central, cloud, ctx)
	probe := &pullRemoteProbe{PullRemote: puller.Remote}
	puller.Remote = probe
	localLANWrite(t, central, ctx, false)
	if err := central.worker.Once(ctx); err != nil {
		t.Fatal(err)
	}
	applyLAN(t, cloud, ctx)
	if err := puller.Once(ctx); err != nil {
		t.Fatal(err)
	}
	claim, err := central.ledger.ClaimPull(ctx, "interrupted")
	if err != nil || claim == nil || !claim.Acknowledge {
		t.Fatal("durable page did not produce receipt work")
	}
	if _, err := probe.Acknowledge(ctx, *claim); err != nil {
		t.Fatal(err)
	}
	// Crash after cloud receipt commit, before the local acknowledgment marker commits.
	if _, err := central.ledger.pool.Exec(ctx, "UPDATE log_service_peer_pulls SET lease_expires_at=clock_timestamp()-interval '1 second'"); err != nil {
		t.Fatal(err)
	}
	if _, err := central.ledger.ClaimPull(ctx, "restarted"); err != nil {
		t.Fatal(err)
	}
	if _, err := central.ledger.pool.Exec(ctx, "UPDATE log_service_peer_pulls SET next_poll_at=clock_timestamp()"); err != nil {
		t.Fatal(err)
	}
	restarted := app.Puller{Ledger: central.ledger, Remote: probe, Worker: "restarted"}
	if err := restarted.Once(ctx); err != nil {
		t.Fatal(err)
	}
	assertCloudPositions(t, central, cloud, ctx, 1, 1, 1, 1)
	if probe.reads != 1 || probe.acks != 2 {
		t.Fatal("restart redownloaded committed data or abandoned its receipt")
	}
	var groups, membership int
	if err := central.ledger.pool.QueryRow(ctx, "SELECT (SELECT count(*) FROM log_service_peer_groups),(SELECT count(*) FROM log_service_peer_pull_groups)").Scan(&groups, &membership); err != nil || groups != 1 || membership != 1 {
		t.Fatal("receipt replay duplicated inbox membership")
	}
	if err := central.ledger.FailPull(ctx, *claim, app.DeliveryFailure{Code: "STALE_FAILURE", Attention: true}); err != nil {
		t.Fatal(err)
	}
	var attention bool
	if err := central.ledger.pool.QueryRow(ctx, "SELECT needs_attention FROM log_service_peer_pulls").Scan(&attention); err != nil || attention {
		t.Fatal("stale failure overwrote restarted progress")
	}
}

// TestCloudMigrationUpgradeRepairAndMissingHistory keeps older data intact and refuses to recreate missing acknowledged state.
func TestCloudMigrationUpgradeRepairAndMissingHistory(t *testing.T) {
	store, ctx := testStore(t)
	all := store.migrations
	store.migrations = all[:6]
	seedPeerStorage(t, store, ctx)
	store.migrations = all
	report, err := store.Prepare(ctx, func() {})
	if err != nil || len(report.AppliedVersions) != len(all)-6 || report.AppliedVersions[0] != 7 {
		t.Fatalf("migration from version six failed: %v", err)
	}
	if _, err := store.pool.Exec(ctx, "DROP INDEX log_service_peer_pull_work_idx"); err != nil {
		t.Fatal(err)
	}
	if report, err := store.Prepare(ctx, func() {}); err != nil || !report.Repaired {
		t.Fatalf("cloud index repair failed: %v", err)
	}
	store.migrations = all[:6]
	if err := store.Verify(ctx); err == nil {
		t.Fatal("older binary accepted cloud schema")
	}
	store.migrations = all
	if _, err := store.pool.Exec(ctx, "DROP TABLE log_service_peer_pull_groups"); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Prepare(ctx, func() {}); err == nil {
		t.Fatal("lost reception history was recreated empty")
	}
}

// TestCloudMigrationFailureRollsBack verifies publication columns, pull state and migration history change atomically.
func TestCloudMigrationFailureRollsBack(t *testing.T) {
	store, ctx := testStore(t)
	all := append([]migration(nil), store.migrations...)
	store.migrations = all[:6]
	if _, err := store.Prepare(ctx, func() {}); err != nil {
		t.Fatal(err)
	}
	store.migrations = append([]migration(nil), all...)
	store.migrations[6].sql += "SELECT missing_cloud_upgrade_function();"
	if _, err := store.Prepare(ctx, func() {}); err == nil {
		t.Fatal("injected cloud upgrade failure committed")
	}
	var version int
	if err := store.pool.QueryRow(ctx, "SELECT max(version) FROM log_service_schema_migrations").Scan(&version); err != nil || version != 6 {
		t.Fatal("failed cloud upgrade advanced history")
	}
	store.migrations = all[:6]
	if err := store.Verify(ctx); err != nil {
		t.Fatal("failed upgrade left partial schema changes")
	}
	store.migrations = all
	if _, err := store.Prepare(ctx, func() {}); err != nil {
		t.Fatal(err)
	}
}

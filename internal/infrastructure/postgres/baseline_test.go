package postgres

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	app "github.com/jawimanagement/log-services/internal/application/peersync"
	domain "github.com/jawimanagement/log-services/internal/domain/peersync"
	"github.com/jawimanagement/log-services/internal/infrastructure/peerclient"
)

// completeBaselineBindings gives every transferred business prerequisite an explicit event owner in isolated fixtures.
func completeBaselineBindings(t *testing.T, node lanNode, ctx context.Context) {
	t.Helper()
	for _, row := range []struct{ kind, id string }{{"events", peerEvent}, {"participant_team", teamA}, {"participant_team", teamB}} {
		if _, err := node.scoring.pool.Exec(ctx, "INSERT INTO log_service_peer_bindings VALUES($1,$2,$3,0)", row.kind, row.id, peerEvent); err != nil {
			t.Fatal(err)
		}
		if _, err := node.scoring.pool.Exec(ctx, "INSERT INTO log_service_peer_ownership(event_id,entity_kind,entity_id,ownership_scope,arena,owner_node_id,authority_epoch,record_version) VALUES($1,$2,$3,'planning',0,$4,1,0)", peerEvent, row.kind, row.id, peerOrigin); err != nil {
			t.Fatal(err)
		}
		if _, err := node.scoring.pool.Exec(ctx, "INSERT INTO log_service_peer_local_grants VALUES($1,$2,'planning',$3,1)", row.kind, row.id, peerOrigin); err != nil {
			t.Fatal(err)
		}
	}
}

// baselineSetup creates a real authenticated cloud connection, scoped source fixtures and an initially missing baseline.
func baselineSetup(t *testing.T) (context.Context, lanNode, lanNode, app.Bootstrapper) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	t.Cleanup(cancel)
	central := newLANNode(t, peerOrigin)
	cloud := newLANNode(t, destinationID)
	enableTestCloud(t, &cloud, ctx)
	for _, node := range []lanNode{central, cloud} {
		node.ledger.SnapshotsEnabled = true
		completeBaselineBindings(t, node, ctx)
	}
	_ = cloudPull(t, central, cloud, ctx)
	if _, err := central.ledger.pool.Exec(ctx, "UPDATE log_service_peer_pulls SET snapshot_required=true"); err != nil {
		t.Fatal(err)
	}
	if _, err := cloud.ledger.pool.Exec(ctx, "UPDATE log_service_peer_progress SET snapshot_required=true"); err != nil {
		t.Fatal(err)
	}
	client := peerclient.New(true)
	t.Cleanup(client.Close)
	worker := app.Bootstrapper{Ledger: central.ledger, Remote: BaselineRemote{Store: central.ledger, Secrets: peerVault(t), Transport: client}, Scoring: central.scoring, Worker: "snapshot-fixture"}
	return ctx, central, cloud, worker
}

// advanceBaseline removes clock waiting only in disposable fixtures so each persisted stage can be exercised deterministically.
func advanceBaseline(t *testing.T, node lanNode, ctx context.Context, worker app.Bootstrapper) {
	t.Helper()
	if _, err := node.ledger.pool.Exec(ctx, "UPDATE log_service_peer_snapshot_installs SET next_attempt_at=clock_timestamp()"); err != nil {
		t.Fatal(err)
	}
	if err := worker.Once(ctx); err != nil {
		t.Fatal(err)
	}
	var attention bool
	var code string
	if err := node.ledger.pool.QueryRow(ctx, "SELECT coalesce(bool_or(state='needs_attention'),false),coalesce(max(error_code),'') FROM log_service_peer_snapshot_installs").Scan(&attention, &code); err != nil {
		t.Fatal(err)
	}
	if attention {
		t.Fatalf("baseline requires attention: %s", code)
	}
}

// TestBaselineHTTPResumeMixedOwnersAndReplay checks the complete wire flow, local preservation and crash recovery after scoring commit.
func TestBaselineHTTPResumeMixedOwnersAndReplay(t *testing.T) {
	ctx, central, cloud, worker := baselineSetup(t)
	// C2 owns planning and has an unsent local update; its schedule number must survive a cloud baseline.
	localLANWrite(t, central, ctx, true)
	group := finishGroup(t)
	if _, err := cloud.scoring.Apply(ctx, group); err != nil {
		t.Fatal(err)
	}
	advanceBaseline(t, central, ctx, worker) // Request; provider remains asynchronous.
	if err := cloud.ledger.buildSnapshot(ctx, cloud.scoring); err != nil {
		t.Fatal(err)
	}
	advanceBaseline(t, central, ctx, worker) // Manifest.
	var pages int
	if err := central.ledger.pool.QueryRow(ctx, "SELECT jsonb_array_length(manifest->'page_digests') FROM log_service_peer_snapshot_installs").Scan(&pages); err != nil {
		t.Fatal(err)
	}
	for range pages {
		advanceBaseline(t, central, ctx, worker)
	}
	// Simulate an interrupted service completion after the independent scoring transaction committed.
	claim, err := central.ledger.ClaimBaseline(ctx, "before-crash")
	if err != nil || claim == nil || claim.State != "applying" {
		t.Fatalf("missing apply claim: %v %+v", err, claim)
	}
	items, err := central.ledger.SnapshotItems(ctx, *claim)
	if err != nil {
		t.Fatal(err)
	}
	receipt, err := central.scoring.InstallSnapshot(ctx, *claim.Manifest, items)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := central.ledger.pool.Exec(ctx, "UPDATE log_service_peer_snapshot_installs SET lease_expires_at=clock_timestamp()-interval '1 second'"); err != nil {
		t.Fatal(err)
	}
	advanceBaseline(t, central, ctx, worker) // Recover source receipt instead of applying again.
	advanceBaseline(t, central, ctx, worker) // Confirm remote cut and resume replay.
	var complete bool
	if err := central.ledger.pool.QueryRow(ctx, "SELECT NOT snapshot_required FROM log_service_peer_pulls").Scan(&complete); err != nil || !complete {
		t.Fatalf("baseline did not finish: %v", err)
	}
	var number int
	var winner, status string
	if err := central.scoring.pool.QueryRow(ctx, "SELECT schedule_number,winner,status FROM match_schedule WHERE id=$1", peerGroup).Scan(&number, &winner, &status); err != nil || number != 5 || winner != teamA || status != "finished" {
		t.Fatalf("mixed ownership was clobbered: number=%d winner=%s status=%s err=%v", number, winner, status, err)
	}
	replay, err := central.scoring.Apply(ctx, group)
	if err != nil || replay.Digest != group.Digest {
		t.Fatalf("unpublished-at-cut replay was not idempotent: %v", err)
	}
	same, err := central.scoring.SnapshotReceipt(ctx, *claim.Manifest)
	if err != nil || same == nil || *same != receipt {
		t.Fatal("snapshot receipt not recoverable")
	}
	var origins int
	if err := central.scoring.pool.QueryRow(ctx, "SELECT count(*) FROM log_service_peer_local_groups").Scan(&origins); err != nil || origins != 1 {
		t.Fatal("snapshot became a new origin change")
	}
}

// TestBaselineRejectsTamperingOwnershipAndRevocation ensures no partial baseline effects survive failures.
func TestBaselineRejectsTamperingOwnershipAndRevocation(t *testing.T) {
	ctx, central, cloud, worker := baselineSetup(t)
	advanceBaseline(t, central, ctx, worker)
	if err := cloud.ledger.buildSnapshot(ctx, cloud.scoring); err != nil {
		t.Fatal(err)
	}
	advanceBaseline(t, central, ctx, worker)
	var raw []byte
	if err := central.ledger.pool.QueryRow(ctx, "SELECT manifest FROM log_service_peer_snapshot_installs").Scan(&raw); err != nil {
		t.Fatal(err)
	}
	var manifest domain.SnapshotManifest
	if err := json.Unmarshal(raw, &manifest); err != nil {
		t.Fatal(err)
	}
	actor := app.Principal{NodeID: central.id, CredentialRevisionID: central.id}
	page, err := cloud.ledger.ReadSnapshotPage(ctx, actor, manifest.ID, 0)
	if err != nil {
		t.Fatal(err)
	}
	page.Items[0].Row["name"] = json.RawMessage(`"tampered"`)
	if _, err := central.ledger.pool.Exec(ctx, "UPDATE log_service_peer_snapshot_installs SET next_attempt_at=clock_timestamp()"); err != nil {
		t.Fatal(err)
	}
	claim, err := central.ledger.ClaimBaseline(ctx, "tamper-fixture")
	if err != nil || claim == nil {
		t.Fatal(err)
	}
	if err := central.ledger.SaveSnapshotPage(ctx, *claim, page); err == nil {
		t.Fatal("tampered page accepted")
	}
	if _, err := central.ledger.pool.Exec(ctx, "UPDATE log_service_peer_snapshot_installs SET lease_expires_at=clock_timestamp()-interval '1 second'"); err != nil {
		t.Fatal(err)
	}
	page, err = cloud.ledger.ReadSnapshotPage(ctx, actor, manifest.ID, 0)
	if err != nil {
		t.Fatal(err)
	}
	// The only page fixture uses a copied authority epoch; an existing recipient rejects a forged transfer.
	for i := range page.Items {
		if page.Items[i].Kind == "row" && page.Items[i].Entity.Kind == "contingent" {
			page.Items[i].Owners[0].Epoch++
		}
	}
	page.Digest, _ = page.ContentDigest()
	manifest.PageDigests[0] = page.Digest
	encoded, _ := json.Marshal(page)
	manifest.ByteCount = len(encoded)
	manifest.Digest, _ = manifest.ContentDigest()
	if _, err := central.scoring.InstallSnapshot(ctx, manifest, page.Items); err == nil {
		t.Fatal("snapshot transferred authority implicitly")
	}
	var count int
	if err := central.scoring.pool.QueryRow(ctx, "SELECT count(*) FROM log_service_peer_snapshot_receipts").Scan(&count); err != nil || count != 0 {
		t.Fatal("failed baseline left a receipt")
	}
	if _, err := cloud.ledger.pool.Exec(ctx, "UPDATE log_service_peer_inbound_credentials SET revoked_at=clock_timestamp() WHERE id=$1", central.id); err != nil {
		t.Fatal(err)
	}
	if _, err := cloud.ledger.ReadSnapshotPage(ctx, actor, manifest.ID, 0); err == nil {
		t.Fatal("revoked credential read cached snapshot")
	}
}

// TestBaselineExportMVCCAndTombstones proves writes committed during page staging fall beyond a consistent data view.
func TestBaselineExportMVCCAndTombstones(t *testing.T) {
	ctx, central, cloud, worker := baselineSetup(t)
	// A second independently owned pool represents a scoring writer during the export's MVCC transaction.
	writerPool, err := pgxpool.NewWithConfig(ctx, cloud.scoring.pool.Config())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(writerPool.Close)
	writer := &Store{pool: writerPool, schema: cloud.scoring.schema}
	advanceBaseline(t, central, ctx, worker)
	job, err := cloud.ledger.claimSnapshotBuild(ctx)
	if err != nil || job == nil {
		t.Fatal(err)
	}
	var changed bool
	manifest, err := cloud.scoring.ExportSnapshot(ctx, cloud.ledger, *job, func(page domain.SnapshotPage) error {
		if !changed {
			changed = true
			if _, err := writer.Apply(ctx, finishGroup(t)); err != nil {
				return err
			}
		}
		return cloud.ledger.saveBuildPage(ctx, *job, page)
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := cloud.ledger.completeSnapshotBuild(ctx, *job, manifest); err != nil {
		t.Fatal(err)
	}
	actor := app.Principal{NodeID: central.id, CredentialRevisionID: central.id}
	page, err := cloud.ledger.ReadSnapshotPage(ctx, actor, job.ID, 0)
	if err != nil {
		t.Fatal(err)
	}
	for _, item := range page.Items {
		if item.Kind == "row" && item.Entity.ID == peerGroup {
			if string(item.Row["status"]) != `"pending"` {
				t.Fatal("MVCC export mixed concurrent versions")
			}
		}
	}
	// A stale snapshot cannot rewind a target with a later foreign stream.
	if _, err := central.scoring.Apply(ctx, finishGroup(t)); err != nil {
		t.Fatal(err)
	}
	if _, err := central.scoring.InstallSnapshot(ctx, manifest, page.Items); err == nil {
		t.Fatal("baseline rewound foreign execution state")
	}
	// Domain tombstones must not carry a live row, regardless of content hash.
	item := page.Items[0]
	for i := range item.Owners {
		item.Owners[i].Deleted = true
	}
	if item.Validate(manifest.Scopes, manifest.Origins) == nil {
		t.Fatal("live row accepted as a tombstone")
	}
}

// TestSnapshotRetentionProtectsOfflineHistory verifies ACK, replay pins, explicit expiry and replay identity retention.
func TestSnapshotRetentionProtectsOfflineHistory(t *testing.T) {
	ctx, central, cloud, _ := baselineSetup(t)
	group := finishGroup(t)
	if _, err := cloud.ledger.Accept(ctx, app.Principal{NodeID: central.id, CredentialRevisionID: central.id}, group); err != nil {
		t.Fatal(err)
	}
	if _, err := cloud.scoring.Apply(ctx, group); err != nil {
		t.Fatal(err)
	}
	receipt, err := cloud.scoring.Receipt(ctx, group.OriginNodeID, group.ID, group.Digest)
	if err != nil {
		t.Fatal(err)
	}
	if err := cloud.ledger.Complete(ctx, *receipt); err != nil {
		t.Fatal(err)
	}
	if _, err := cloud.ledger.pool.Exec(ctx, "UPDATE log_service_peer_groups SET received_at=clock_timestamp()-interval '60 days'; UPDATE log_service_peer_retention SET enabled=true"); err != nil {
		t.Fatal(err)
	}
	if err := cloud.ledger.RetainPeerHistory(ctx); err != nil {
		t.Fatal(err)
	}
	var count int
	if err := cloud.ledger.pool.QueryRow(ctx, "SELECT count(*) FROM log_service_peer_feed").Scan(&count); err != nil || count != 1 {
		t.Fatal("unacknowledged supported node lost history")
	}
	if _, err := cloud.ledger.pool.Exec(ctx, "UPDATE log_service_peer_progress SET received_position=1,applied_position=1; UPDATE log_service_peer_retention SET last_run_at=NULL"); err != nil {
		t.Fatal(err)
	}
	if err := cloud.ledger.RetainPeerHistory(ctx); err != nil {
		t.Fatal(err)
	}
	if err := cloud.ledger.pool.QueryRow(ctx, "SELECT count(*) FROM log_service_peer_feed").Scan(&count); err != nil || count != 0 {
		t.Fatal("acknowledged old feed not retired")
	}
	var retired bool
	if err := cloud.ledger.pool.QueryRow(ctx, "SELECT canonical_content IS NULL FROM log_service_peer_groups").Scan(&retired); err != nil || !retired {
		t.Fatal("safe payload not retired")
	}
	ack, err := cloud.ledger.Accept(ctx, app.Principal{NodeID: central.id, CredentialRevisionID: central.id}, group)
	if err != nil || ack.Digest != group.Digest {
		t.Fatal("payload retirement lost idempotency")
	}
}

// TestBaselineFreshObserverAndRetainedTombstone restores foreign-owned prerequisites and removes only a proven deleted row.
func TestBaselineFreshObserverAndRetainedTombstone(t *testing.T) {
	ctx, central, cloud, worker := baselineSetup(t)
	// Fresh inserts validate complete properties; this older fixture's historical empty JSON is not a valid new schedule.
	if _, err := cloud.scoring.pool.Exec(ctx, "UPDATE log_service_peer_local_control SET enabled=false"); err != nil {
		t.Fatal(err)
	}
	properties := `{"red":{"status":"pending","score":{"total":0,"properties":{}},"winner_status":{"status":"pending","remarks":null}},"blue":{"status":"pending","score":{"total":0,"properties":{}},"winner_status":{"status":"pending","remarks":null}}}`
	if _, err := cloud.scoring.pool.Exec(ctx, "UPDATE match_schedule SET properties=$1", properties); err != nil {
		t.Fatal(err)
	}
	if _, err := cloud.scoring.pool.Exec(ctx, "UPDATE log_service_peer_local_control SET enabled=true"); err != nil {
		t.Fatal(err)
	}
	// This observer owns no event fields. Remove only its disposable business fixture to exercise true creation order.
	for _, node := range []lanNode{central, cloud} {
		for _, sql := range []string{"UPDATE log_service_peer_ownership SET owner_node_id=$1", "UPDATE log_service_peer_local_grants SET owner_node_id=$1"} {
			if _, err := node.scoring.pool.Exec(ctx, sql, peerEvent); err != nil {
				t.Fatal(err)
			}
		}
	}
	if _, err := central.scoring.pool.Exec(ctx, "UPDATE log_service_peer_local_control SET enabled=false; TRUNCATE match_schedule,participant_team,contingent,events CASCADE; DELETE FROM log_service_peer_ownership; DELETE FROM log_service_peer_local_grants; DELETE FROM log_service_peer_bindings; UPDATE log_service_peer_local_control SET enabled=true"); err != nil {
		t.Fatal(err)
	}
	for _, node := range []lanNode{central, cloud} {
		if _, err := node.scoring.pool.Exec(ctx, "INSERT INTO log_service_peer_bindings VALUES('contingent',$1,$2,0)", actorID, peerEvent); err != nil {
			t.Fatal(err)
		}
		if _, err := node.scoring.pool.Exec(ctx, "INSERT INTO log_service_peer_ownership(event_id,entity_kind,entity_id,ownership_scope,arena,owner_node_id,authority_epoch,record_version,deleted) VALUES($2,'contingent',$1,'planning',0,$2,1,1,$3)", actorID, peerEvent, node.id == cloud.id); err != nil {
			t.Fatal(err)
		}
		if _, err := node.scoring.pool.Exec(ctx, "INSERT INTO log_service_peer_local_grants VALUES('contingent',$1,'planning',$2,1)", actorID, peerEvent); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := central.scoring.pool.Exec(ctx, "UPDATE log_service_peer_local_control SET enabled=false; INSERT INTO events VALUES('"+actorID+"','unrelated local event'); INSERT INTO contingent VALUES('"+actorID+"',NULL,'stale deleted row'); UPDATE log_service_peer_local_control SET enabled=true"); err != nil {
		t.Fatal(err)
	}
	advanceBaseline(t, central, ctx, worker)
	if err := cloud.ledger.buildSnapshot(ctx, cloud.scoring); err != nil {
		t.Fatal(err)
	}
	advanceBaseline(t, central, ctx, worker)
	var pages int
	if err := central.ledger.pool.QueryRow(ctx, "SELECT jsonb_array_length(manifest->'page_digests') FROM log_service_peer_snapshot_installs").Scan(&pages); err != nil {
		t.Fatal(err)
	}
	for range pages {
		advanceBaseline(t, central, ctx, worker)
	}
	advanceBaseline(t, central, ctx, worker)
	advanceBaseline(t, central, ctx, worker)
	var count int
	if err := central.scoring.pool.QueryRow(ctx, "SELECT count(*) FROM participant_team").Scan(&count); err != nil || count != 2 {
		t.Fatal("fresh FK graph was not restored", err)
	}
	if err := central.scoring.pool.QueryRow(ctx, "SELECT count(*) FROM contingent WHERE id=$1", actorID).Scan(&count); err != nil || count != 0 {
		t.Fatal("proven tombstone did not delete stale row", err)
	}
	var deleted bool
	if err := central.scoring.pool.QueryRow(ctx, "SELECT deleted FROM log_service_peer_ownership WHERE entity_kind='contingent' AND entity_id=$1", actorID).Scan(&deleted); err != nil || !deleted {
		t.Fatal("tombstone fence was lost", err)
	}
	var untouched string
	if err := central.scoring.pool.QueryRow(ctx, "SELECT name FROM events WHERE id=$1", actorID).Scan(&untouched); err != nil || untouched != "unrelated local event" {
		t.Fatal("unrelated event overwritten", err)
	}
	if err := central.scoring.pool.QueryRow(ctx, "SELECT password FROM users WHERE id=$1", actorID).Scan(&untouched); err != nil || untouched != "unchanged-secret" {
		t.Fatal("accounts copied or changed", err)
	}
}

// TestBaselineInterruptedBuildAndExpiredCursor ensures lost MVCC exports restart privately and old readers require a baseline.
func TestBaselineInterruptedBuildAndExpiredCursor(t *testing.T) {
	ctx, central, cloud, worker := baselineSetup(t)
	advanceBaseline(t, central, ctx, worker)
	job, err := cloud.ledger.claimSnapshotBuild(ctx)
	if err != nil || job == nil {
		t.Fatal(err)
	}
	if _, err := cloud.scoring.ExportSnapshot(ctx, cloud.ledger, *job, func(page domain.SnapshotPage) error { return cloud.ledger.saveBuildPage(ctx, *job, page) }); err != nil {
		t.Fatal(err)
	}
	actor := app.Principal{NodeID: central.id, CredentialRevisionID: central.id}
	if _, err := cloud.ledger.ReadSnapshotPage(ctx, actor, job.ID, 0); err == nil {
		t.Fatal("unfinished export exposed a page")
	}
	if _, err := cloud.ledger.pool.Exec(ctx, "UPDATE log_service_peer_snapshots SET lease_expires_at=clock_timestamp()-interval '1 second'"); err != nil {
		t.Fatal(err)
	}
	if err := cloud.ledger.buildSnapshot(ctx, cloud.scoring); err != nil {
		t.Fatal(err)
	}
	status, err := cloud.ledger.ReadSnapshot(ctx, actor, job.ID)
	if err != nil || status.Manifest == nil {
		t.Fatal("interrupted build did not restart", err)
	}
	// Simulate a supported retained cursor boundary, independent of wall-clock ordering.
	if _, err := cloud.ledger.pool.Exec(ctx, "UPDATE log_service_peer_subscriptions SET next_position=3,retained_from=2; UPDATE log_service_peer_progress SET snapshot_required=false"); err != nil {
		t.Fatal(err)
	}
	page, err := cloud.ledger.Read(ctx, actor, domain.Cursor{SubscriptionID: central.id, Generation: 1, Position: "0"}, app.PageLimit{Groups: domain.MaxFeedGroups, Bytes: domain.MaxFeedBytes})
	if err != nil || !page.SnapshotRequired || len(page.Groups) != 0 {
		t.Fatal("expired cursor was silently skipped", err)
	}
}

// TestBaselineResumesAfterVerifiedPage proves a restarted worker continues at its durable page rather than redownloading it.
func TestBaselineResumesAfterVerifiedPage(t *testing.T) {
	ctx, central, cloud, worker := baselineSetup(t)
	if _, err := cloud.scoring.pool.Exec(ctx, "UPDATE log_service_peer_local_control SET enabled=false"); err != nil {
		t.Fatal(err)
	}
	if _, err := cloud.scoring.pool.Exec(ctx, "INSERT INTO contingent SELECT log_service_peer_random_id(),$1,'extra '||n::text FROM generate_series(1,300) n", peerEvent); err != nil {
		t.Fatal(err)
	}
	if _, err := cloud.scoring.pool.Exec(ctx, "INSERT INTO log_service_peer_bindings SELECT 'contingent',id,events_id,0 FROM contingent WHERE NOT EXISTS(SELECT 1 FROM log_service_peer_bindings b WHERE b.entity_kind='contingent' AND b.entity_id=contingent.id)"); err != nil {
		t.Fatal(err)
	}
	if _, err := cloud.scoring.pool.Exec(ctx, "INSERT INTO log_service_peer_ownership(event_id,entity_kind,entity_id,ownership_scope,arena,owner_node_id,authority_epoch,record_version) SELECT event_id,entity_kind,entity_id,'planning',0,$1,1,0 FROM log_service_peer_bindings b WHERE entity_kind='contingent' AND NOT EXISTS(SELECT 1 FROM log_service_peer_ownership o WHERE o.entity_kind=b.entity_kind AND o.entity_id=b.entity_id)", peerEvent); err != nil {
		t.Fatal(err)
	}
	if _, err := cloud.scoring.pool.Exec(ctx, "INSERT INTO log_service_peer_local_grants SELECT entity_kind,entity_id,ownership_scope,owner_node_id,authority_epoch FROM log_service_peer_ownership ON CONFLICT DO NOTHING; UPDATE log_service_peer_local_control SET enabled=true"); err != nil {
		t.Fatal(err)
	}
	advanceBaseline(t, central, ctx, worker)
	if err := cloud.ledger.buildSnapshot(ctx, cloud.scoring); err != nil {
		t.Fatal(err)
	}
	advanceBaseline(t, central, ctx, worker)
	advanceBaseline(t, central, ctx, worker)
	claim, err := central.ledger.ClaimBaseline(ctx, "interrupted-downloader")
	if err != nil || claim == nil || claim.State != "downloading" || claim.NextPage != 1 {
		t.Fatalf("checkpoint missing: %+v %v", claim, err)
	}
	if _, err := central.ledger.pool.Exec(ctx, "UPDATE log_service_peer_snapshot_installs SET lease_expires_at=clock_timestamp()-interval '1 second'"); err != nil {
		t.Fatal(err)
	}
	advanceBaseline(t, central, ctx, worker)
	var pages int
	if err := central.ledger.pool.QueryRow(ctx, "SELECT downloaded_pages FROM log_service_peer_snapshot_installs").Scan(&pages); err != nil || pages != 2 {
		t.Fatal("restart did not resume the missing page", err)
	}
	if err := central.ledger.FailBaseline(ctx, *claim, app.DeliveryFailure{Code: "STALE_WORKER", Attention: true}); err != nil {
		t.Fatal(err)
	}
	advanceBaseline(t, central, ctx, worker)
	advanceBaseline(t, central, ctx, worker)
	var count int
	if err := central.scoring.pool.QueryRow(ctx, "SELECT count(*) FROM contingent").Scan(&count); err != nil || count != 301 {
		t.Fatal("multipage baseline did not merge", err)
	}
}

// TestRetentionSupportExpiryRequiresRecoveryAndPinsReplay checks that expiry alone cannot discard unacknowledged changes.
func TestRetentionSupportExpiryRequiresRecoveryAndPinsReplay(t *testing.T) {
	ctx, central, cloud, worker := baselineSetup(t)
	group := finishGroup(t)
	if _, err := cloud.ledger.Accept(ctx, app.Principal{NodeID: central.id, CredentialRevisionID: central.id}, group); err != nil {
		t.Fatal(err)
	}
	if _, err := cloud.scoring.Apply(ctx, group); err != nil {
		t.Fatal(err)
	}
	receipt, err := cloud.scoring.Receipt(ctx, group.OriginNodeID, group.ID, group.Digest)
	if err != nil {
		t.Fatal(err)
	}
	if err := cloud.ledger.Complete(ctx, *receipt); err != nil {
		t.Fatal(err)
	}
	if _, err := cloud.ledger.pool.Exec(ctx, "UPDATE log_service_peer_groups SET received_at=clock_timestamp()-interval '60 days'; UPDATE log_service_peer_subscriptions SET support_until=clock_timestamp()-interval '1 day'; UPDATE log_service_peer_retention SET enabled=true"); err != nil {
		t.Fatal(err)
	}
	if err := cloud.ledger.RetainPeerHistory(ctx); err != nil {
		t.Fatal(err)
	}
	var count int
	if err := cloud.ledger.pool.QueryRow(ctx, "SELECT count(*) FROM log_service_peer_feed").Scan(&count); err != nil || count != 1 {
		t.Fatal("expiry discarded history without recovery", err)
	}
	advanceBaseline(t, central, ctx, worker)
	if err := cloud.ledger.buildSnapshot(ctx, cloud.scoring); err != nil {
		t.Fatal(err)
	}
	if _, err := cloud.ledger.pool.Exec(ctx, "UPDATE log_service_peer_retention SET last_run_at=NULL"); err != nil {
		t.Fatal(err)
	}
	if err := cloud.ledger.RetainPeerHistory(ctx); err != nil {
		t.Fatal(err)
	}
	if err := cloud.ledger.pool.QueryRow(ctx, "SELECT count(*) FROM log_service_peer_feed").Scan(&count); err != nil || count != 0 {
		t.Fatal("covered expired history not pruned", err)
	}
	var required bool
	if err := cloud.ledger.pool.QueryRow(ctx, "SELECT snapshot_required FROM log_service_peer_progress").Scan(&required); err != nil || !required {
		t.Fatal("expired subscriber not gated for recovery", err)
	}
	// Reconfirming this ready baseline remains possible even though its covered prefix has been removed.
	advanceBaseline(t, central, ctx, worker)
	advanceBaseline(t, central, ctx, worker)
	advanceBaseline(t, central, ctx, worker)
	advanceBaseline(t, central, ctx, worker)
	if err := central.ledger.pool.QueryRow(ctx, "SELECT NOT snapshot_required FROM log_service_peer_pulls").Scan(&required); err != nil || !required {
		t.Fatal("recovery after pruning failed", err)
	}
	// A later group stays outside the immutable baseline and arrives through the ordinary post-cut feed.
	group.ID = destinationID
	group.Sequence = 2
	group.OriginTransactionID = "post-snapshot-change"
	group.Changes = []domain.Change{{ID: destinationID, Entity: domain.Entity{Kind: "contingent", ID: teamA}, Scope: domain.Planning, Operation: domain.Patch, Version: domain.Version{OwnerNodeID: peerEvent, Epoch: 1, Expected: 0, Result: 1}, Fields: map[string]json.RawMessage{"name": json.RawMessage(`"after snapshot"`)}}}
	sealIncoming(t, &group)
	if _, err := cloud.ledger.Accept(ctx, app.Principal{NodeID: central.id, CredentialRevisionID: central.id}, group); err != nil {
		t.Fatal(err)
	}
	if _, err := cloud.scoring.Apply(ctx, group); err != nil {
		t.Fatal(err)
	}
	receipt, err = cloud.scoring.Receipt(ctx, group.OriginNodeID, group.ID, group.Digest)
	if err != nil {
		t.Fatal(err)
	}
	if err := cloud.ledger.Complete(ctx, *receipt); err != nil {
		t.Fatal(err)
	}
	client := peerclient.New(true)
	t.Cleanup(client.Close)
	puller := app.Puller{Ledger: central.ledger, Remote: CloudRemote{Store: central.ledger, Secrets: peerVault(t), Transport: client}, Worker: "post-baseline"}
	if err := puller.Once(ctx); err != nil {
		t.Fatal(err)
	}
	applyLAN(t, central, ctx)
	var name string
	if err := central.scoring.pool.QueryRow(ctx, "SELECT name FROM contingent WHERE id=$1", teamA).Scan(&name); err != nil || name != "after snapshot" {
		t.Fatal("post-cut replay missed newer data", err)
	}
}

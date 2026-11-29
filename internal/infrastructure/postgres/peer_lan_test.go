package postgres

import (
	"bytes"
	"context"
	"encoding/base64"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/jawimanagement/log-services/internal/application/integrations"
	app "github.com/jawimanagement/log-services/internal/application/peersync"
	domain "github.com/jawimanagement/log-services/internal/domain/peersync"
	"github.com/jawimanagement/log-services/internal/infrastructure/peerclient"
	"github.com/jawimanagement/log-services/internal/presentation/peerhttp"
)

// lanNode owns independent temporary scoring/service schemas and the real authenticated HTTP boundary.
type lanNode struct {
	id              string
	ledger, scoring *Store
	worker          app.Forwarder
	server          *httptest.Server
}

// newLANNode provisions explicit test baselines and credentials without changing installation environments.
func newLANNode(t *testing.T, id string) lanNode {
	t.Helper()
	ledger, ctx := testStore(t)
	if _, err := ledger.Prepare(ctx, func() {}); err != nil {
		t.Fatal(err)
	}
	scoring, _ := scoringApplyFixture(t)
	if _, err := scoring.pool.Exec(ctx, "UPDATE log_service_peer_local_control SET node_id=$1", id); err != nil {
		t.Fatal(err)
	}
	if _, err := ledger.pool.Exec(ctx, "UPDATE log_service_control SET enabled=true"); err != nil {
		t.Fatal(err)
	}
	vault := peerVault(t)
	for _, peer := range []string{peerEvent, peerOrigin, destinationID} {
		if _, err := ledger.pool.Exec(ctx, "INSERT INTO log_service_peer_nodes(id,name,capabilities,is_local) VALUES($1,$1,ARRAY['arena','centralized'],$2)", peer, peer == id); err != nil {
			t.Fatal(err)
		}
		if peer == id {
			continue
		}
		if _, err := ledger.pool.Exec(ctx, "INSERT INTO log_service_peers(node_id,endpoint,enabled) VALUES($1,'http://localhost:3011',true)", peer); err != nil {
			t.Fatal(err)
		}
		token := id + "." + base64.RawURLEncoding.EncodeToString(bytes.Repeat([]byte{7}, 32))
		ciphertext, _ := vault.EncryptPeerCredential(token, peer)
		if _, err := ledger.pool.Exec(ctx, "INSERT INTO log_service_peer_credentials(id,peer_node_id,secret_ciphertext) VALUES($1,$1,$2)", peer, ciphertext); err != nil {
			t.Fatal(err)
		}
		if _, err := ledger.pool.Exec(ctx, "INSERT INTO log_service_peer_inbound_credentials(id,peer_node_id,token_hash) VALUES($1,$1,sha256($2))", peer, bytes.Repeat([]byte{7}, 32)); err != nil {
			t.Fatal(err)
		}
		if _, err := ledger.pool.Exec(ctx, "INSERT INTO log_service_peer_inbound_grants(id,peer_node_id,revision_number,scopes,origin_node_ids,enabled) VALUES($1,$1,1,$2,$3,true)", peer, `[{"event_id":"`+peerEvent+`","all_arenas":true}]`, []string{peerEvent, peerOrigin, destinationID}); err != nil {
			t.Fatal(err)
		}
	}
	client := peerclient.New(true)
	t.Cleanup(client.Close)
	server := httptest.NewServer(peerhttp.Handler(ledger, app.Receiver{Store: ledger}))
	t.Cleanup(server.Close)
	return lanNode{id: id, ledger: ledger, scoring: scoring, server: server,
		worker: app.Forwarder{Ledger: ledger, Delivery: PeerSender{Store: ledger, Secrets: vault, Transport: client}, WorkerID: "lan-fixture"}}
}

// linkLAN freezes route membership only for explicit A1-C1-A2 neighbors; no direct A1-A2 route exists.
func linkLAN(t *testing.T, from, to lanNode, ctx context.Context) {
	t.Helper()
	if _, err := from.ledger.pool.Exec(ctx, "UPDATE log_service_peers SET endpoint=$1 WHERE node_id=$2", to.server.URL, to.id); err != nil {
		t.Fatal(err)
	}
	if _, err := from.ledger.pool.Exec(ctx, "INSERT INTO log_service_peer_routes(id,peer_node_id,revision_number,scopes,credential_revision_id,enabled) VALUES($1,$1,1,$2,$1,true)", to.id, `[{"event_id":"`+peerEvent+`","all_arenas":true}]`); err != nil {
		t.Fatal(err)
	}
}

// localLANWrite commits an actual guarded source write and success audit before capture/forwarding.
func localLANWrite(t *testing.T, node lanNode, ctx context.Context, planning bool) domain.Group {
	t.Helper()
	tx, err := node.scoring.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer rollback(tx)
	intent := "execution"
	if planning {
		intent = "planning"
	}
	if _, err := tx.Exec(ctx, "SELECT set_config('log_service.peer_intent',$1,true)", intent); err != nil {
		t.Fatal(err)
	}
	if planning {
		_, err = tx.Exec(ctx, "UPDATE match_schedule SET schedule_number=5 WHERE id=$1", peerGroup)
	} else {
		g := finishGroup(t)
		_, err = tx.Exec(ctx, "UPDATE match_schedule SET status='finished',winner=$1,properties=$2,updated_at=1,updated_by=$3 WHERE id=$4", teamA, string(g.Changes[0].Fields["properties"]), actorID, peerGroup)
	}
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO logs(id,operation,status,data,reference_table,reference_column,reference_value,created_at,increment,processed)
 VALUES($1,'update','success','{}','match_schedule','id',$2,1,1,false)`, integrations.NewID(), peerGroup); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	group, err := node.scoring.NextLocal(ctx)
	if err != nil || group.ID == "" {
		t.Fatalf("local commit did not produce a sealed group: %v", err)
	}
	capture := app.LocalCapture{OriginNodeID: node.id, Source: node.scoring, Ledger: node.ledger}
	if err := capture.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	return group
}

// applyLAN drains real incoming scoring transactions and their recoverable service completion.
func applyLAN(t *testing.T, node lanNode, ctx context.Context) {
	t.Helper()
	application := app.Application{Ledger: node.ledger, Scoring: node.scoring}
	if err := application.Drain(ctx); err != nil {
		t.Fatal(err)
	}
}

// TestPeerLANForwardingAndReversePlanning verifies A1 -> C1 -> A2, original identity, no loops and reverse field ownership.
func TestPeerLANForwardingAndReversePlanning(t *testing.T) {
	a1 := newLANNode(t, peerEvent)
	c1 := newLANNode(t, peerOrigin)
	a2 := newLANNode(t, destinationID)
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	for _, pair := range [][2]lanNode{{a1, c1}, {c1, a1}, {c1, a2}, {a2, c1}} {
		linkLAN(t, pair[0], pair[1], ctx)
	}
	original := localLANWrite(t, a1, ctx, false)
	if err := a1.worker.Once(ctx); err != nil {
		t.Fatal(err)
	}
	// The relay cannot send a received group until its own scoring application commits.
	if claim, err := c1.ledger.ClaimForward(ctx, "fixture-worker"); err != nil || claim != nil {
		t.Fatal("relay forwarded unapplied business data")
	}
	applyLAN(t, c1, ctx)
	if err := c1.worker.Once(ctx); err != nil {
		t.Fatal(err)
	}
	applyLAN(t, a2, ctx)
	for _, node := range []lanNode{c1, a2} {
		var digest, winner string
		if err := node.ledger.pool.QueryRow(ctx, "SELECT digest FROM log_service_peer_groups WHERE origin_node_id=$1 AND group_id=$2", a1.id, original.ID).Scan(&digest); err != nil || digest != original.Digest {
			t.Fatal("relay replaced the original identity/content")
		}
		if err := node.scoring.pool.QueryRow(ctx, "SELECT red_corner FROM match_schedule WHERE id=$1", destinationID).Scan(&winner); err != nil || winner != teamA {
			t.Fatal("remote result/projection did not reach scoring storage")
		}
		var origins int
		if err := node.scoring.pool.QueryRow(ctx, "SELECT count(*) FROM log_service_peer_local_groups").Scan(&origins); err != nil || origins != 0 {
			t.Fatal("relay or target re-originated a received event")
		}
	}
	var loops int
	if err := a2.ledger.pool.QueryRow(ctx, "SELECT count(*) FROM log_service_peer_forwarding").Scan(&loops); err != nil || loops != 0 {
		t.Fatal("target scheduled a loop to sender/origin")
	}
	planning := localLANWrite(t, c1, ctx, true)
	for range 2 {
		if err := c1.worker.Once(ctx); err != nil {
			t.Fatal(err)
		}
	}
	for _, node := range []lanNode{a1, a2} {
		applyLAN(t, node, ctx)
		var number, version int
		var status string
		if err := node.scoring.pool.QueryRow(ctx, "SELECT schedule_number,status FROM match_schedule WHERE id=$1", peerGroup).Scan(&number, &status); err != nil || number != 5 || status != "finished" {
			t.Fatalf("reverse planning clobbered execution on %s: %v", node.id, err)
		}
		if err := node.scoring.pool.QueryRow(ctx, "SELECT record_version FROM log_service_peer_ownership WHERE entity_id=$1 AND ownership_scope='execution'", peerGroup).Scan(&version); err != nil || version != 1 {
			t.Fatal("planning changed execution's independent version")
		}
		var state string
		if err := node.ledger.pool.QueryRow(ctx, "SELECT state FROM log_service_peer_applications WHERE origin_node_id=$1 AND group_id=$2", c1.id, planning.ID).Scan(&state); err != nil || state != "applied" {
			t.Fatalf("reverse planning did not apply on %s", node.id)
		}
	}
}

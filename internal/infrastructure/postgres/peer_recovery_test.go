package postgres

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/jawimanagement/log-services/internal/application/integrations"
	config "github.com/jawimanagement/log-services/internal/application/peerconfig"
	app "github.com/jawimanagement/log-services/internal/application/peersync"
	domain "github.com/jawimanagement/log-services/internal/domain/peersync"
	"github.com/jawimanagement/log-services/internal/presentation/httpapi"
)

// TestIncomingRecoveryRetainsHistoryAndRechecksAuthority proves retry cannot force a conflicting change through.
func TestIncomingRecoveryRetainsHistoryAndRechecksAuthority(t *testing.T) {
	ledger, ctx, actor := incomingFixture(t)
	source, _ := scoringApplyFixture(t)
	service := &config.Service{Store: ledger, Flags: config.RuntimeFlags{Apply: true}}
	g := incomingGroup(t)
	ref := config.ApplicationRef{OriginNodeID: g.OriginNodeID, GroupID: g.ID}
	if _, err := ledger.Accept(ctx, actor, g); err != nil {
		t.Fatal(err)
	}
	// A mismatched epoch is a real source conflict, not an operator-editable queue flag.
	if _, err := source.pool.Exec(ctx, "UPDATE log_service_peer_ownership SET authority_epoch=2 WHERE entity_id=$1 AND ownership_scope='execution'", peerGroup); err != nil {
		t.Fatal(err)
	}
	worker := app.Application{Ledger: ledger, Scoring: source}
	if err := worker.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	page, err := service.Applications(ctx, config.ApplicationRef{})
	if err != nil || len(page.Items) != 1 || page.Items[0].State != "conflict" {
		t.Fatalf("source conflict missing from incoming queue: %+v %v", page, err)
	}
	service.Flags.Apply = false
	if err := service.RetryApplication(ctx, ref, actorID); err == nil {
		t.Fatal("retry accepted a disabled application role")
	}
	service.Flags.Apply = true
	if err := service.RetryApplication(ctx, ref, actorID); err != nil {
		t.Fatal(err)
	}
	if _, err := ledger.pool.Exec(ctx, "UPDATE log_service_control SET enabled=false"); err != nil {
		t.Fatal(err)
	}
	if err := worker.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	paused, err := service.Applications(ctx, config.ApplicationRef{})
	if err != nil || paused.Items[0].ClaimCount != 1 || paused.Items[0].State != "received" {
		t.Fatal("manual retry bypassed the global processing pause", err)
	}
	if _, err := ledger.pool.Exec(ctx, "UPDATE log_service_control SET enabled=true"); err != nil {
		t.Fatal(err)
	}
	if err := worker.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	page, err = service.Applications(ctx, config.ApplicationRef{})
	if err != nil || page.Items[0].State != "conflict" || page.Items[0].ClaimCount != 2 {
		t.Fatal("retry bypassed authority fencing", err)
	}
	history, err := service.ApplicationHistory(ctx, ref, 0)
	if err != nil || len(history.Items) != 2 || history.Items[0].ClaimNumber != 2 || history.Items[1].Outcome != "conflict" {
		t.Fatal("retry discarded or renumbered attempt history", err)
	}
	// Repair the temporary fixture's policy, then race two explicit confirmations.
	if _, err := source.pool.Exec(ctx, "UPDATE log_service_peer_ownership SET authority_epoch=1 WHERE entity_id=$1 AND ownership_scope='execution'", peerGroup); err != nil {
		t.Fatal(err)
	}
	var success atomic.Int32
	var wait sync.WaitGroup
	for range 2 {
		wait.Add(1)
		go func() {
			defer wait.Done()
			if service.RetryApplication(ctx, ref, actorID) == nil {
				success.Add(1)
			}
		}()
	}
	wait.Wait()
	if success.Load() != 1 {
		t.Fatal("duplicate confirmations started multiple retry cycles")
	}
	if err := worker.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	page, err = service.Applications(ctx, config.ApplicationRef{})
	if err != nil || len(page.Items) != 0 {
		t.Fatal("applied original remains unresolved", err)
	}
	history, err = service.ApplicationHistory(ctx, ref, 0)
	if err != nil || len(history.Items) != 3 || history.Items[0].Outcome != "succeeded" {
		t.Fatal("successful retry lost the preceding conflict attempts", err)
	}
	if err := service.RetryApplication(ctx, ref, actorID); err == nil {
		t.Fatal("already applied group was eligible for manual replay")
	}
	var audits, effects int
	if err := ledger.pool.QueryRow(ctx, "SELECT count(*) FROM log_service_peer_config_audit WHERE action='peer_application_retry'").Scan(&audits); err != nil || audits != 2 {
		t.Fatal("manual retries were not audited exactly once", err)
	}
	if err := source.pool.QueryRow(ctx, "SELECT count(*) FROM logs").Scan(&effects); err != nil || effects != 1 {
		t.Fatal("retry repeated scoring side effects", err)
	}
}

// TestIncomingRecoveryPaginationAndAmbiguousReceipt covers bounded cursors, strict HTTP and commit recovery.
func TestIncomingRecoveryPaginationAndAmbiguousReceipt(t *testing.T) {
	ledger, ctx, actor := incomingFixture(t)
	service := &config.Service{Store: ledger, Flags: config.RuntimeFlags{Apply: true}}
	var first domain.Group
	for i := 1; i <= 53; i++ {
		g := incomingGroup(t)
		g.ID, g.Sequence, g.OriginTransactionID = integrations.NewID(), uint64(i), fmt.Sprintf("pg:recovery:%d", i)
		sealIncoming(t, &g)
		if _, err := ledger.Accept(ctx, actor, g); err != nil {
			t.Fatal(err)
		}
		if i == 1 {
			first = g
		}
	}
	// Equal timestamps exercise both identity tie-breakers rather than relying on timestamp precision.
	if _, err := ledger.pool.Exec(ctx, "UPDATE log_service_peer_groups SET received_at='2026-11-28T00:00:00Z'"); err != nil {
		t.Fatal(err)
	}
	page, err := service.Applications(ctx, config.ApplicationRef{})
	if err != nil || len(page.Items) != 50 || page.Next == nil {
		t.Fatal("incoming pagination did not bound the first page", err)
	}
	next, err := service.Applications(ctx, *page.Next)
	if err != nil || len(next.Items) != 3 || next.Next != nil {
		t.Fatal("incoming page cursor skipped or duplicated updates", err)
	}
	seen := map[config.ApplicationRef]bool{}
	for _, item := range append(page.Items, next.Items...) {
		if seen[item.ApplicationRef] {
			t.Fatal("incoming cursor duplicated an identity at a timestamp tie")
		}
		seen[item.ApplicationRef] = true
	}
	// A worker may complete the cursor group between requests; its retained identity is still a valid anchor.
	if _, err := ledger.pool.Exec(ctx, "UPDATE log_service_peer_applications SET state='applied',applied_at=clock_timestamp() WHERE origin_node_id=$1 AND group_id=$2", page.Next.OriginNodeID, page.Next.GroupID); err != nil {
		t.Fatal(err)
	}
	continued, err := service.Applications(ctx, *page.Next)
	if err != nil || len(continued.Items) != 3 {
		t.Fatal("completing the cursor group invalidated pagination", err)
	}
	ref := config.ApplicationRef{OriginNodeID: first.OriginNodeID, GroupID: first.ID}
	// Populate immutable history to exercise the exclusive newest-first cursor.
	for i := 1; i <= 27; i++ {
		if _, err := ledger.pool.Exec(ctx, `INSERT INTO log_service_peer_application_attempts(id,origin_node_id,group_id,claim_number,outcome,lease_expires_at,finished_at,error_code)
 VALUES($1,$2,$3,$4,'conflict',clock_timestamp()+interval '1 minute',clock_timestamp(),'AUTHORITY_MISMATCH')`, integrations.NewID(), ref.OriginNodeID, ref.GroupID, i); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := ledger.pool.Exec(ctx, "UPDATE log_service_peer_applications SET state='needs_attention',claim_count=27,attempt_count=3 WHERE group_id=$1", ref.GroupID); err != nil {
		t.Fatal(err)
	}
	history, err := service.ApplicationHistory(ctx, ref, 0)
	if err != nil || len(history.Items) != 25 || history.NextBefore == nil || history.Items[0].ClaimNumber != 27 {
		t.Fatal("history first page was not bounded/newest first", err)
	}
	older, err := service.ApplicationHistory(ctx, ref, *history.NextBefore)
	if err != nil || len(older.Items) != 2 || older.Items[0].ClaimNumber != 2 || older.NextBefore != nil {
		t.Fatal("history cursor skipped or duplicated attempts", err)
	}
	source, _ := scoringApplyFixture(t)
	if _, err := source.Apply(ctx, first); err != nil {
		t.Fatal(err)
	}
	if err := service.RetryApplication(ctx, ref, actorID); err != nil {
		t.Fatal(err)
	}
	worker := app.Application{Ledger: ledger, Scoring: source}
	if err := worker.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	var count int
	if err := source.pool.QueryRow(ctx, "SELECT count(*) FROM logs").Scan(&count); err != nil || count != 1 {
		t.Fatal("ambiguous source receipt was reapplied", err)
	}
	// Requests are validated before touching history or queue state.
	handler := httpapi.Handler(nil, "private-management-token", nil, service)
	for _, path := range []string{"/v1/peers/applications?after_group_id=" + ref.GroupID, "/v1/peers/applications?extra=true", "/v1/peers/applications?after_group_id=x&after_group_id=y", "/v1/peers/applications/" + ref.OriginNodeID + "/" + ref.GroupID + "/attempts?before_claim=01"} {
		request := httptest.NewRequest("GET", path, nil)
		request.Header.Set("Authorization", "Bearer private-management-token")
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request)
		if response.Code != 400 {
			t.Fatalf("ambiguous recovery query returned %d", response.Code)
		}
	}
	request := httptest.NewRequest("POST", "/v1/peers/applications/"+ref.OriginNodeID+"/"+ref.GroupID+"/retry", bytes.NewBufferString(`{"confirmed":false}`))
	request.Header.Set("Authorization", "Bearer private-management-token")
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("X-Actor-ID", actorID)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != 400 {
		t.Fatal("retry accepted missing confirmation")
	}
	data, _ := json.Marshal(history)
	if bytes.Contains(data, []byte("canonical_content")) || bytes.Contains(data, []byte("properties")) {
		t.Fatal("history leaked business content")
	}
}

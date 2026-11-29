package postgres

import (
	"bytes"
	"encoding/json"
	"net/http/httptest"
	"testing"

	"github.com/jawimanagement/log-services/internal/application/integrations"
	config "github.com/jawimanagement/log-services/internal/application/peerconfig"
	app "github.com/jawimanagement/log-services/internal/application/peersync"
	domain "github.com/jawimanagement/log-services/internal/domain/peersync"
	"github.com/jawimanagement/log-services/internal/presentation/httpapi"
)

// TestIncomingRetryAuditRollbackAndPredecessorFence verifies that operator recovery cannot create unaudited or reordered work.
func TestIncomingRetryAuditRollbackAndPredecessorFence(t *testing.T) {
	ledger, ctx, actor := incomingFixture(t)
	service := &config.Service{Store: ledger, Flags: config.RuntimeFlags{Apply: true}}
	first := incomingGroup(t)
	second := incomingGroup(t)
	second.ID, second.Sequence, second.OriginTransactionID = integrations.NewID(), 2, "pg:recovery:second"
	second.Changes[0].Version.Expected, second.Changes[0].Version.Result = 1, 2
	sealIncoming(t, &second)
	for _, group := range []domain.Group{first, second} {
		if _, err := ledger.Accept(ctx, actor, group); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := ledger.pool.Exec(ctx, "UPDATE log_service_peer_applications SET state='needs_attention',attempt_count=3,error_code='TEMPORARY_STORAGE_ERROR'"); err != nil {
		t.Fatal(err)
	}
	ref := config.ApplicationRef{OriginNodeID: second.OriginNodeID, GroupID: second.ID}
	// Fail the audit after the conditional queue update; the entire management transaction must roll back.
	if _, err := ledger.pool.Exec(ctx, `CREATE FUNCTION fixture_reject_recovery_audit() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'fixture audit unavailable'; END $$;
 CREATE TRIGGER fixture_reject_recovery_audit BEFORE INSERT ON log_service_peer_config_audit FOR EACH ROW EXECUTE FUNCTION fixture_reject_recovery_audit()`); err != nil {
		t.Fatal(err)
	}
	if err := service.RetryApplication(ctx, ref, actorID); err == nil {
		t.Fatal("retry committed without its required operator audit")
	}
	var state string
	var attempts, audits int
	if err := ledger.pool.QueryRow(ctx, "SELECT state,attempt_count FROM log_service_peer_applications WHERE group_id=$1", second.ID).Scan(&state, &attempts); err != nil || state != "needs_attention" || attempts != 3 {
		t.Fatal("audit failure left a partially requeued update", err)
	}
	if _, err := ledger.pool.Exec(ctx, "DROP TRIGGER fixture_reject_recovery_audit ON log_service_peer_config_audit"); err != nil {
		t.Fatal(err)
	}
	if err := service.RetryApplication(ctx, ref, actorID); err != nil {
		t.Fatal(err)
	}
	if claim, err := ledger.ClaimApplication(ctx); err != nil || claim != nil {
		t.Fatal("retry allowed a later group to overtake an unresolved predecessor", err)
	}
	if err := service.RetryApplication(ctx, config.ApplicationRef{OriginNodeID: first.OriginNodeID, GroupID: first.ID}, actorID); err != nil {
		t.Fatal(err)
	}
	claim, err := ledger.ClaimApplication(ctx)
	if err != nil || claim == nil || claim.Group.ID != first.ID {
		t.Fatal("earliest repaired original did not retain priority", err)
	}
	if err := service.RetryApplication(ctx, config.ApplicationRef{OriginNodeID: first.OriginNodeID, GroupID: first.ID}, actorID); err == nil {
		t.Fatal("retry replaced an active worker claim")
	}
	if err := ledger.FailApplication(ctx, *claim, app.ApplyFailure{State: domain.Waiting, Code: "WAITING_PREDECESSOR"}); err != nil {
		t.Fatal(err)
	}
	if err := service.RetryApplication(ctx, config.ApplicationRef{OriginNodeID: first.OriginNodeID, GroupID: first.ID}, actorID); err == nil {
		t.Fatal("dependency waiting was treated as a manually failed update")
	}
	if err := ledger.pool.QueryRow(ctx, "SELECT count(*) FROM log_service_peer_config_audit WHERE action='peer_application_retry'").Scan(&audits); err != nil || audits != 2 {
		t.Fatal("retry audit contains failed or duplicate confirmations", err)
	}
}

// TestIncomingRecoveryPrivateHTTP verifies actual management JSON, bearer checks, safe errors and the confirmed audited mutation.
func TestIncomingRecoveryPrivateHTTP(t *testing.T) {
	ledger, ctx, actor := incomingFixture(t)
	group := incomingGroup(t)
	if _, err := ledger.Accept(ctx, actor, group); err != nil {
		t.Fatal(err)
	}
	if _, err := ledger.pool.Exec(ctx, "UPDATE log_service_peer_applications SET state='conflict',attempt_count=1,error_code='AUTHORITY_MISMATCH'"); err != nil {
		t.Fatal(err)
	}
	service := &config.Service{Store: ledger, Flags: config.RuntimeFlags{Apply: true}}
	handler := httpapi.Handler(nil, "private-management-token", nil, service)
	root := "/v1/peers/applications"
	item := root + "/" + group.OriginNodeID + "/" + group.ID
	for _, test := range []struct {
		method, path, body, token string
		status                    int
	}{
		{"GET", root, "", "", 401},
		{"GET", item + "/attempts", "", "wrong", 401},
		{"POST", item + "/retry", `{"confirmed":true}`, "wrong", 401},
		{"GET", root, "", "private-management-token", 200},
		{"GET", item + "/attempts", "", "private-management-token", 200},
		{"GET", root, `{}`, "private-management-token", 400},
		{"POST", item + "/retry", `{"confirmed":true,"confirmed":false}`, "private-management-token", 400},
		{"POST", item + "/retry?force=true", `{"confirmed":true}`, "private-management-token", 400},
		{"POST", item + "/retry", `{"confirmed":true}`, "private-management-token", 200},
		{"POST", item + "/retry", `{"confirmed":true}`, "private-management-token", 409},
	} {
		request := httptest.NewRequest(test.method, test.path, bytes.NewBufferString(test.body))
		request.Header.Set("Authorization", "Bearer "+test.token)
		request.Header.Set("Content-Type", "application/json")
		request.Header.Set("X-Actor-ID", actorID)
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request)
		if response.Code != test.status || response.Header().Get("Cache-Control") != "no-store" {
			t.Fatalf("%s %s returned %d instead of %d", test.method, test.path, response.Code, test.status)
		}
		if test.status == 200 {
			var body map[string]json.RawMessage
			if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
				t.Fatal("successful recovery response was not JSON", err)
			}
			if test.method == "GET" && (body["items"] == nil || bytes.Contains(response.Body.Bytes(), []byte("canonical_content"))) {
				t.Fatal("management read violated its safe response projection")
			}
		}
	}
}

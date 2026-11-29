package httpapi

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	app "github.com/jawimanagement/log-services/internal/application/peerconfig"
)

// fakePeers records only the activation commands that pass the strict private boundary.
type fakePeers struct {
	PeerUseCases
	transfers   []app.ExecutionTransfer
	activations []app.ActivationRequest
	adoptions   []string
	enables     int
}

func (f *fakePeers) TransferExecution(_ context.Context, input app.ExecutionTransfer, _ string) (app.TransferResult, error) {
	f.transfers = append(f.transfers, input)
	return app.TransferResult{}, nil
}
func (f *fakePeers) ActivatePeer(_ context.Context, _ string, input app.ActivationRequest, _ string) (app.ActivationResult, error) {
	f.activations = append(f.activations, input)
	return app.ActivationResult{}, nil
}
func (f *fakePeers) AdoptScope(_ context.Context, scope, _ string) (app.AdoptionResult, error) {
	f.adoptions = append(f.adoptions, scope)
	return app.AdoptionResult{}, nil
}
func (f *fakePeers) EnablePeerMode(context.Context, string) (app.PeerModeView, error) {
	f.enables++
	return app.PeerModeView{}, nil
}

// TestActivationRoutesRequireExactConfirmedBodies admits only complete, confirmed activation commands.
func TestActivationRoutesRequireExactConfirmedBodies(t *testing.T) {
	const actor = "01JAAAAAAAAAAAAAAAAAAAAAAA"
	const id = "01JAAAAAAAAAAAAAAAAAAAAAAB"
	peers := &fakePeers{}
	handler := Handler(&fakeManagement{}, "secret", nil, peers)
	for _, tc := range []struct {
		name, path, body string
		want             int
	}{
		{"transfer", "/v1/peers/authorities/execution", `{"event_id":"` + id + `","arena":2,"owner_node_id":"` + id + `","expected_epoch":1,"fence_sequence":null,"confirmed":true}`, 200},
		{"transfer fence", "/v1/peers/authorities/execution", `{"event_id":"` + id + `","arena":2,"owner_node_id":"` + id + `","expected_epoch":1,"fence_sequence":7,"confirmed":true}`, 200},
		{"transfer unconfirmed", "/v1/peers/authorities/execution", `{"event_id":"` + id + `","arena":2,"owner_node_id":"` + id + `","expected_epoch":1,"fence_sequence":null,"confirmed":false}`, 400},
		{"transfer missing fence key", "/v1/peers/authorities/execution", `{"event_id":"` + id + `","arena":2,"owner_node_id":"` + id + `","expected_epoch":1,"confirmed":true}`, 400},
		{"activate", "/v1/peers/" + id + "/activate", `{"revision_id":"` + id + `","cloud_generation":null,"confirmed":true}`, 200},
		{"activate extra", "/v1/peers/" + id + "/activate", `{"revision_id":"` + id + `","cloud_generation":null,"confirmed":true,"force":true}`, 400},
		{"adopt", "/v1/peers/mode/adopt", `{"scope_id":"` + id + `","confirmed":true}`, 200},
		{"adopt unconfirmed", "/v1/peers/mode/adopt", `{"scope_id":"` + id + `","confirmed":false}`, 400},
		{"enable", "/v1/peers/mode/enable", `{"confirmed":true}`, 200},
		{"enable empty", "/v1/peers/mode/enable", `{}`, 400},
	} {
		request := httptest.NewRequest(http.MethodPost, tc.path, strings.NewReader(tc.body))
		request.Header.Set("Authorization", "Bearer secret")
		request.Header.Set("Content-Type", "application/json")
		request.Header.Set("X-Actor-ID", actor)
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request)
		if response.Code != tc.want {
			t.Fatalf("%s: status %d body %s", tc.name, response.Code, response.Body.String())
		}
	}
	if len(peers.transfers) != 2 || peers.transfers[0].FenceSequence != nil || *peers.transfers[1].FenceSequence != 7 || peers.transfers[0].Arena != 2 {
		t.Fatalf("transfer commands decoded incorrectly: %+v", peers.transfers)
	}
	if len(peers.activations) != 1 || peers.activations[0].RevisionID != id || len(peers.adoptions) != 1 || peers.enables != 1 {
		t.Fatal("unexpected command admission")
	}
}

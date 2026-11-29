package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	app "github.com/jawimanagement/log-services/internal/application/peerconfig"
	"github.com/jawimanagement/log-services/internal/infrastructure/peerwire"
	"io"
	"mime"
	"net/http"
	"reflect"
	"strings"
)

// PeerUseCases adds private configuration without making the replication repositories public HTTP dependencies.
type PeerUseCases interface {
	PeerRecoveryUseCases
	Read(context.Context) (app.Configuration, error)
	SaveLocal(context.Context, app.LocalSettings, string) (app.LocalView, error)
	SavePeer(context.Context, app.PeerSettings, string) (app.PeerView, error)
	TestPeer(context.Context, string, string, string) (app.ProbeResult, error)
	IssueCredential(context.Context, string, string) (app.Credential, error)
	PausePeer(context.Context, string, string) error
	RetryForward(context.Context, string, string) error
	ReadAuthorities(context.Context) (app.AuthorityRegistryView, error)
	AssignAuthority(context.Context, app.AuthorityAssignment, string) (app.AuthorityRegistryView, error)
	ReadPeerMode(context.Context) (app.PeerModeView, error)
	AdoptScope(context.Context, string, string) (app.AdoptionResult, error)
	EnablePeerMode(context.Context, string) (app.PeerModeView, error)
	ActivatePeer(context.Context, string, app.ActivationRequest, string) (app.ActivationResult, error)
	TransferExecution(context.Context, app.ExecutionTransfer, string) (app.TransferResult, error)
}

// registerPeers attaches saved drafts and identity verification; it deliberately exposes no activation bypass.
func registerPeers(mux *http.ServeMux, service PeerUseCases) {
	registerPeerRecovery(mux, service)
	probes := make(chan struct{}, 2)
	mux.HandleFunc("POST /v1/peers/forwarding/{id}/retry", func(w http.ResponseWriter, r *http.Request) {
		if !peersReady(w, service) || !peerConfirmation(w, r) {
			return
		}
		err := service.RetryForward(r.Context(), r.PathValue("id"), r.Header.Get("X-Actor-ID"))
		peerResponse(w, map[string]bool{"scheduled": err == nil}, err)
	})
	mux.HandleFunc("GET /v1/peers/authorities", func(w http.ResponseWriter, r *http.Request) {
		if !peersReady(w, service) {
			return
		}
		if r.URL.RawQuery != "" || r.ContentLength != 0 || len(r.TransferEncoding) > 0 {
			peerResponse(w, nil, &app.Error{Status: 400, Code: "INVALID_REQUEST", Message: "The authority registry read takes no parameters"})
			return
		}
		result, err := service.ReadAuthorities(r.Context())
		peerResponse(w, result, err)
	})
	// Assignment is create-only and needs no separate confirmation: it never changes an existing owner.
	mux.HandleFunc("POST /v1/peers/authorities", func(w http.ResponseWriter, r *http.Request) {
		if !peersReady(w, service) {
			return
		}
		var input app.AuthorityAssignment
		if !peerBody(w, r, &input) {
			return
		}
		result, err := service.AssignAuthority(r.Context(), input, r.Header.Get("X-Actor-ID"))
		peerResponse(w, result, err)
	})
	mux.HandleFunc("POST /v1/peers/authorities/execution", func(w http.ResponseWriter, r *http.Request) {
		if !peersReady(w, service) {
			return
		}
		var input struct {
			EventID       string  `json:"event_id"`
			Arena         int     `json:"arena"`
			OwnerNodeID   string  `json:"owner_node_id"`
			ExpectedEpoch uint64  `json:"expected_epoch"`
			FenceSequence *uint64 `json:"fence_sequence" peer:"nullable"`
			Confirmed     bool    `json:"confirmed"`
		}
		if !peerBody(w, r, &input) || !confirmed(w, input.Confirmed) {
			return
		}
		transfer := app.ExecutionTransfer{EventID: input.EventID, Arena: input.Arena, OwnerNodeID: input.OwnerNodeID, ExpectedEpoch: input.ExpectedEpoch, FenceSequence: input.FenceSequence}
		result, err := service.TransferExecution(r.Context(), transfer, r.Header.Get("X-Actor-ID"))
		peerResponse(w, result, err)
	})
	mux.HandleFunc("GET /v1/peers/mode", func(w http.ResponseWriter, r *http.Request) {
		if !peersReady(w, service) {
			return
		}
		if r.URL.RawQuery != "" || r.ContentLength != 0 || len(r.TransferEncoding) > 0 {
			peerResponse(w, nil, &app.Error{Status: 400, Code: "INVALID_REQUEST", Message: "The peer mode read takes no parameters"})
			return
		}
		result, err := service.ReadPeerMode(r.Context())
		peerResponse(w, result, err)
	})
	mux.HandleFunc("POST /v1/peers/mode/adopt", func(w http.ResponseWriter, r *http.Request) {
		if !peersReady(w, service) {
			return
		}
		var input struct {
			ScopeID   string `json:"scope_id"`
			Confirmed bool   `json:"confirmed"`
		}
		if !peerBody(w, r, &input) || !confirmed(w, input.Confirmed) {
			return
		}
		result, err := service.AdoptScope(r.Context(), input.ScopeID, r.Header.Get("X-Actor-ID"))
		peerResponse(w, result, err)
	})
	mux.HandleFunc("POST /v1/peers/mode/enable", func(w http.ResponseWriter, r *http.Request) {
		if !peersReady(w, service) || !peerConfirmation(w, r) {
			return
		}
		result, err := service.EnablePeerMode(r.Context(), r.Header.Get("X-Actor-ID"))
		peerResponse(w, result, err)
	})
	mux.HandleFunc("POST /v1/peers/{id}/activate", func(w http.ResponseWriter, r *http.Request) {
		if !peersReady(w, service) {
			return
		}
		var input struct {
			RevisionID      string  `json:"revision_id"`
			CloudGeneration *uint64 `json:"cloud_generation" peer:"nullable"`
			Confirmed       bool    `json:"confirmed"`
		}
		if !peerBody(w, r, &input) || !confirmed(w, input.Confirmed) {
			return
		}
		select {
		case probes <- struct{}{}:
			defer func() { <-probes }()
		default:
			peerResponse(w, nil, &appErrorBusy)
			return
		}
		result, err := service.ActivatePeer(r.Context(), r.PathValue("id"), app.ActivationRequest{RevisionID: input.RevisionID, CloudGeneration: input.CloudGeneration}, r.Header.Get("X-Actor-ID"))
		peerResponse(w, result, err)
	})
	mux.HandleFunc("GET /v1/peers", func(w http.ResponseWriter, r *http.Request) {
		if !peersReady(w, service) {
			return
		}
		result, err := service.Read(r.Context())
		peerResponse(w, result, err)
	})
	mux.HandleFunc("PUT /v1/peers/node", func(w http.ResponseWriter, r *http.Request) {
		if !peersReady(w, service) {
			return
		}
		var input app.LocalSettings
		if !peerBody(w, r, &input) {
			return
		}
		result, err := service.SaveLocal(r.Context(), input, r.Header.Get("X-Actor-ID"))
		peerResponse(w, result, err)
	})
	mux.HandleFunc("POST /v1/peers", func(w http.ResponseWriter, r *http.Request) {
		if !peersReady(w, service) {
			return
		}
		var input app.PeerSettings
		if !peerBody(w, r, &input) {
			return
		}
		result, err := service.SavePeer(r.Context(), input, r.Header.Get("X-Actor-ID"))
		peerResponse(w, result, err)
	})
	mux.HandleFunc("POST /v1/peers/{id}/test", func(w http.ResponseWriter, r *http.Request) {
		if !peersReady(w, service) {
			return
		}
		var input struct {
			RevisionID string `json:"revision_id"`
		}
		if !peerBody(w, r, &input) {
			return
		}
		select {
		case probes <- struct{}{}:
			defer func() { <-probes }()
		default:
			peerResponse(w, nil, &appErrorBusy)
			return
		}
		result, err := service.TestPeer(r.Context(), r.PathValue("id"), input.RevisionID, r.Header.Get("X-Actor-ID"))
		peerResponse(w, result, err)
	})
	mux.HandleFunc("POST /v1/peers/{id}/credential", func(w http.ResponseWriter, r *http.Request) {
		if !peersReady(w, service) {
			return
		}
		if !peerConfirmation(w, r) {
			return
		}
		result, err := service.IssueCredential(r.Context(), r.PathValue("id"), r.Header.Get("X-Actor-ID"))
		peerResponse(w, result, err)
	})
	mux.HandleFunc("POST /v1/peers/{id}/pause", func(w http.ResponseWriter, r *http.Request) {
		if !peersReady(w, service) {
			return
		}
		if !peerConfirmation(w, r) {
			return
		}
		err := service.PausePeer(r.Context(), r.PathValue("id"), r.Header.Get("X-Actor-ID"))
		peerResponse(w, map[string]bool{"paused": err == nil}, err)
	})
}

var appErrorBusy = app.Error{Status: 429, Code: "PEER_TEST_BUSY", Message: "Peer connection tests are busy; try again shortly"}

// confirmed rejects an explicit operator command that was decoded without confirmation.
func confirmed(w http.ResponseWriter, value bool) bool {
	if !value {
		peerResponse(w, nil, &app.Error{Status: 400, Code: "CONFIRMATION_REQUIRED", Message: "Confirm this operation"})
	}
	return value
}

// peerConfirmation requires the caller to explicitly confirm a credential replacement or traffic pause.
func peerConfirmation(w http.ResponseWriter, r *http.Request) bool {
	var input struct {
		Confirmed bool `json:"confirmed"`
	}
	if !peerBody(w, r, &input) {
		return false
	}
	if !input.Confirmed {
		peerResponse(w, nil, &app.Error{Status: 400, Code: "CONFIRMATION_REQUIRED", Message: "Confirm this operation"})
		return false
	}
	return true
}

// peersReady leaves status/database integrations available without optional source/key configuration.
func peersReady(w http.ResponseWriter, service PeerUseCases) bool {
	if service != nil {
		return true
	}
	peerResponse(w, nil, &app.Error{Status: 503, Code: "PEERS_NOT_CONFIGURED", Message: "Peer configuration requires stable source identity and encryption settings"})
	return false
}

// peerResponse emits stable metadata-only errors; raw network, SQL and secret values never reach the browser.
func peerResponse(w http.ResponseWriter, result any, err error) {
	w.Header().Set("Content-Type", "application/json")
	if err != nil {
		safe := &app.Error{Status: 503, Code: "PEER_CONFIGURATION_UNAVAILABLE", Message: "Peer configuration is unavailable"}
		var known *app.Error
		if errors.As(err, &known) {
			safe = known
		}
		w.WriteHeader(safe.Status)
		_ = json.NewEncoder(w).Encode(map[string]string{"error": safe.Code, "message": safe.Message})
		return
	}
	_ = json.NewEncoder(w).Encode(result)
}

// peerBody validates the complete case-sensitive envelope before constructing a private management command.
func peerBody(w http.ResponseWriter, r *http.Request, input any) bool {
	media, params, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || len(r.Header.Values("Content-Type")) != 1 || r.Header.Get("Content-Encoding") != "" || media != "application/json" || (len(params) > 0 && (len(params) != 1 || !strings.EqualFold(params["charset"], "utf-8"))) {
		peerResponse(w, nil, &app.Error{Status: 415, Code: "UNSUPPORTED_CONTENT_TYPE", Message: "Use uncompressed application/json"})
		return false
	}
	if !actorID.MatchString(r.Header.Get("X-Actor-ID")) {
		peerResponse(w, nil, &app.Error{Status: 400, Code: "ACTOR_REQUIRED", Message: "Verified actor required"})
		return false
	}
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 32768))
	if err != nil {
		peerResponse(w, nil, &app.Error{Status: 413, Code: "REQUEST_TOO_LARGE", Message: "Peer request is too large"})
		return false
	}
	fields, nullable := []string{}, []string{}
	kind := reflect.TypeOf(input).Elem()
	for i := 0; i < kind.NumField(); i++ {
		name := strings.Split(kind.Field(i).Tag.Get("json"), ",")[0]
		fields = append(fields, name)
		if kind.Field(i).Tag.Get("peer") == "nullable" {
			nullable = append(nullable, name)
		}
	}
	if _, err := peerwire.ObjectWithNullable(raw, fields, nullable, 32768); err != nil {
		peerResponse(w, nil, &app.Error{Status: 400, Code: "INVALID_REQUEST", Message: "Use the exact, unique peer configuration fields"})
		return false
	}
	if err := json.Unmarshal(raw, input); err != nil {
		peerResponse(w, nil, &app.Error{Status: 400, Code: "INVALID_REQUEST", Message: "Invalid peer configuration values"})
		return false
	}
	return true
}

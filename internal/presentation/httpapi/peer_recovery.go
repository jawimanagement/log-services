package httpapi

import (
	"context"
	"net/http"
	"net/url"
	"strconv"

	app "github.com/jawimanagement/log-services/internal/application/peerconfig"
)

// PeerRecoveryUseCases exposes safe operational metadata and confirmed retry without a payload-editing endpoint.
type PeerRecoveryUseCases interface {
	Applications(context.Context, app.ApplicationRef) (app.ApplicationPage, error)
	ApplicationHistory(context.Context, app.ApplicationRef, int) (app.AttemptPage, error)
	RetryApplication(context.Context, app.ApplicationRef, string) error
	ForwardingHistory(context.Context, string, int) (app.DeliveryAttemptPage, error)
	PullHistory(context.Context, string, int) (app.PullAttemptPage, error)
}

// registerPeerRecovery keeps incoming conflict inspection and retries on the private authenticated management listener.
func registerPeerRecovery(mux *http.ServeMux, service PeerUseCases) {
	mux.HandleFunc("GET /v1/peers/applications", func(w http.ResponseWriter, r *http.Request) {
		if !peersReady(w, service) {
			return
		}
		query, ok := recoveryQuery(w, r, "after_origin_node_id", "after_group_id")
		if !ok {
			return
		}
		result, err := service.Applications(r.Context(), app.ApplicationRef{OriginNodeID: query.Get("after_origin_node_id"), GroupID: query.Get("after_group_id")})
		peerResponse(w, result, err)
	})
	mux.HandleFunc("GET /v1/peers/applications/{origin}/{group}/attempts", func(w http.ResponseWriter, r *http.Request) {
		if !peersReady(w, service) {
			return
		}
		query, ok := recoveryQuery(w, r, "before_claim")
		if !ok {
			return
		}
		before := 0
		if value, present := query["before_claim"]; present {
			n, err := strconv.ParseInt(value[0], 10, 32)
			if err != nil || n <= 0 || strconv.FormatInt(n, 10) != value[0] {
				peerResponse(w, nil, &app.Error{Status: 400, Code: "INVALID_REQUEST", Message: "Use a positive history cursor"})
				return
			}
			before = int(n)
		}
		result, err := service.ApplicationHistory(r.Context(), recoveryRef(r), before)
		peerResponse(w, result, err)
	})
	mux.HandleFunc("GET /v1/peers/forwarding/{id}/attempts", func(w http.ResponseWriter, r *http.Request) {
		if before, ok := historyCursor(w, r, service, "before"); ok {
			result, err := service.ForwardingHistory(r.Context(), r.PathValue("id"), before)
			peerResponse(w, result, err)
		}
	})
	mux.HandleFunc("GET /v1/peers/pulls/{id}/attempts", func(w http.ResponseWriter, r *http.Request) {
		if before, ok := historyCursor(w, r, service, "before_claim"); ok {
			result, err := service.PullHistory(r.Context(), r.PathValue("id"), before)
			peerResponse(w, result, err)
		}
	})
	mux.HandleFunc("POST /v1/peers/applications/{origin}/{group}/retry", func(w http.ResponseWriter, r *http.Request) {
		if !peersReady(w, service) || !peerConfirmation(w, r) {
			return
		}
		if r.URL.RawQuery != "" {
			peerResponse(w, nil, &app.Error{Status: 400, Code: "INVALID_REQUEST", Message: "Retry does not accept query parameters"})
			return
		}
		err := service.RetryApplication(r.Context(), recoveryRef(r), r.Header.Get("X-Actor-ID"))
		peerResponse(w, map[string]bool{"scheduled": err == nil}, err)
	})
}

// historyCursor reads an optional positive exclusive cursor under the strict pagination rules.
func historyCursor(w http.ResponseWriter, r *http.Request, service PeerUseCases, name string) (int, bool) {
	if !peersReady(w, service) {
		return 0, false
	}
	query, ok := recoveryQuery(w, r, name)
	if !ok {
		return 0, false
	}
	value, present := query[name]
	if !present {
		return 0, true
	}
	n, err := strconv.ParseInt(value[0], 10, 32)
	if err != nil || n <= 0 || strconv.FormatInt(n, 10) != value[0] {
		peerResponse(w, nil, &app.Error{Status: 400, Code: "INVALID_REQUEST", Message: "Use a positive history cursor"})
		return 0, false
	}
	return int(n), true
}

// recoveryRef keeps both original identities explicit even when an update arrived through an intermediary.
func recoveryRef(r *http.Request) app.ApplicationRef {
	return app.ApplicationRef{OriginNodeID: r.PathValue("origin"), GroupID: r.PathValue("group")}
}

// recoveryQuery rejects duplicate, unknown or body-backed pagination inputs before any repository call.
func recoveryQuery(w http.ResponseWriter, r *http.Request, allowed ...string) (url.Values, bool) {
	query, err := url.ParseQuery(r.URL.RawQuery)
	valid := err == nil && len(r.URL.RawQuery) <= 512 && r.ContentLength == 0 && len(r.TransferEncoding) == 0
	for key, values := range query {
		known := false
		for _, candidate := range allowed {
			known = known || key == candidate
		}
		valid = valid && known && len(values) == 1 && values[0] != ""
	}
	if !valid {
		peerResponse(w, nil, &app.Error{Status: 400, Code: "INVALID_REQUEST", Message: "Use only the documented, unique pagination parameters without a request body"})
	}
	return query, valid
}

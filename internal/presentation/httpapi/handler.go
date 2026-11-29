// Package httpapi serves a private management boundary for the scoring backend.
package httpapi

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"io"
	"mime"
	"net/http"
	"regexp"
	"strings"
	"time"

	"github.com/jawimanagement/log-services/internal/application/management"
)

// UseCases selects management behavior without importing a database implementation.
type UseCases interface {
	Status(context.Context) (management.Status, error)
	SetEnabled(context.Context, bool, string) (management.Status, error)
}

var actorID = regexp.MustCompile(`^[0-9A-HJKMNP-TV-Z]{26}$`)

// Handler requires a server-side bearer token on every route; browsers use the scoring API.
func Handler(app UseCases, token string, databases IntegrationUseCases, peers ...PeerUseCases) http.Handler {
	mux := http.NewServeMux()
	registerIntegrations(mux, databases)
	var peerConfig PeerUseCases
	if len(peers) == 1 {
		peerConfig = peers[0]
	}
	registerPeers(mux, peerConfig)
	mux.HandleFunc("GET /v1/status", func(w http.ResponseWriter, r *http.Request) {
		result, err := app.Status(r.Context())
		respond(w, result, err)
	})
	mux.HandleFunc("PUT /v1/control", func(w http.ResponseWriter, r *http.Request) {
		media, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
		if err != nil || media != "application/json" || r.Header.Get("Content-Encoding") != "" {
			http.Error(w, "Unsupported content type", http.StatusUnsupportedMediaType)
			return
		}
		actor := r.Header.Get("X-Actor-ID")
		if !actorID.MatchString(actor) {
			http.Error(w, "Verified actor required", http.StatusBadRequest)
			return
		}
		r.Body = http.MaxBytesReader(w, r.Body, 1024)
		decoder := json.NewDecoder(r.Body)
		// This endpoint admits exactly one boolean field and rejects duplicates and trailing values.
		start, err := decoder.Token()
		if err != nil || start != json.Delim('{') {
			http.Error(w, "Invalid control body", 400)
			return
		}
		key, err := decoder.Token()
		if err != nil || key != "enabled" {
			http.Error(w, "enabled is required", 400)
			return
		}
		value, err := decoder.Token()
		enabled, valid := value.(bool)
		if err != nil || !valid {
			http.Error(w, "enabled must be boolean", 400)
			return
		}
		end, err := decoder.Token()
		if err != nil || end != json.Delim('}') {
			http.Error(w, "Unexpected control fields", 400)
			return
		}
		if _, err := decoder.Token(); err != io.EOF {
			http.Error(w, "Unexpected trailing content", 400)
			return
		}
		result, err := app.SetEnabled(r.Context(), enabled, actor)
		respond(w, result, err)
	})
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		if token == "" || subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+token)) != 1 {
			http.Error(w, "Authentication required", 401)
			return
		}
		timeout := 5 * time.Second
		if strings.HasPrefix(r.URL.Path, "/v1/databases") {
			timeout = 20 * time.Second
		}
		if strings.HasPrefix(r.URL.Path, "/v1/peers") {
			timeout = 12 * time.Second
		}
		ctx, cancel := context.WithTimeout(r.Context(), timeout)
		defer cancel()
		mux.ServeHTTP(w, r.WithContext(ctx))
	})
}

// respond maps infrastructure failures to a stable message without disclosing credentials.
func respond(w http.ResponseWriter, result management.Status, err error) {
	if err != nil {
		http.Error(w, "Service database unavailable", 503)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(result)
}

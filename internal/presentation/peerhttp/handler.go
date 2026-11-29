package peerhttp

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"regexp"
	"strings"
	"sync"
	"time"

	app "github.com/jawimanagement/log-services/internal/application/peersync"
	domain "github.com/jawimanagement/log-services/internal/domain/peersync"
)

// Receiving owns durable application acceptance without exposing HTTP to the use case.
type Receiving interface {
	Receive(context.Context, app.Principal, domain.Group) (domain.Acknowledgment, error)
}

// Inspecting reads authorized receipt metadata; it never returns a captured business payload.
type Inspecting interface {
	Inspect(context.Context, app.Principal, string, string) (domain.Acknowledgment, error)
}

var credentialID = regexp.MustCompile(`^[0-7][0-9A-HJKMNP-TV-Z]{25}$`)

// admission provides fixed-memory global rate and concurrency limits before expensive authentication.
type admission struct {
	mu     sync.Mutex
	tokens float64
	last   time.Time
	active chan struct{}
}

// admit permits a burst of 64 and refills at 32 requests/second, with at most four in-flight requests.
func (a *admission) admit(now time.Time) bool {
	a.mu.Lock()
	a.tokens = min(64, a.tokens+now.Sub(a.last).Seconds()*32)
	a.last = now
	if a.tokens < 1 {
		a.mu.Unlock()
		return false
	}
	a.tokens--
	a.mu.Unlock()
	select {
	case a.active <- struct{}{}:
		return true
	default:
		return false
	}
}

// Handler exposes whole-group acceptance and receipt checks; management and scoring write routes remain separate.
func Handler(auth app.Authentication, receiver Receiving, feeds ...CloudFeed) http.Handler {
	gate := &admission{tokens: 64, last: time.Now(), active: make(chan struct{}, 4)}
	feedGate := make(chan struct{}, 2)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		partsPath := strings.Split(r.URL.Path, "/")
		status := len(partsPath) == 6 && strings.Join(partsPath[:4], "/") == "/v1/sync/groups" && credentialID.MatchString(partsPath[4]) && credentialID.MatchString(partsPath[5])
		feed := len(feeds) == 1 && feeds[0] != nil && r.URL.Path == "/v1/sync/feed"
		feedAck := len(feeds) == 1 && feeds[0] != nil && r.URL.Path == "/v1/sync/feed/acknowledge"
		identityProvider, hasIdentity := auth.(IdentityAccess)
		identity := hasIdentity && r.URL.Path == "/v1/sync/identity"
		var snapshots app.Snapshots
		if len(feeds) == 1 {
			snapshots, _ = feeds[0].(app.Snapshots)
		}
		snapshotRoute := snapshotRouteKind(partsPath, snapshots != nil)
		if (r.URL.Path != "/v1/sync/groups" && !status && !feed && !feedAck && snapshotRoute == 0 && !identity) || (!feed && r.URL.RawQuery != "") || r.URL.ForceQuery || r.URL.EscapedPath() != r.URL.Path {
			failure(w, 404, "NOT_FOUND")
			return
		}
		method := http.MethodPost
		if status || feed || snapshotRoute == 2 || snapshotRoute == 3 || identity {
			method = http.MethodGet
		}
		if r.Method != method {
			w.Header().Set("Allow", method)
			failure(w, 405, "METHOD_NOT_ALLOWED")
			return
		}
		if !gate.admit(time.Now()) {
			w.Header().Set("Retry-After", "1")
			failure(w, 429, "RECEIVER_BUSY")
			return
		}
		defer func() { <-gate.active }()
		if feed {
			select {
			case feedGate <- struct{}{}:
				defer func() { <-feedGate }()
			default:
				w.Header().Set("Retry-After", "1")
				failure(w, 429, "RECEIVER_BUSY")
				return
			}
		}
		ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
		defer cancel()
		if len(r.Header.Values("Authorization")) != 1 {
			failure(w, 401, "UNAUTHENTICATED")
			return
		}
		parts := strings.Split(strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "), ".")
		if !strings.HasPrefix(r.Header.Get("Authorization"), "Bearer ") || len(parts) != 2 || !credentialID.MatchString(parts[0]) {
			failure(w, 401, "UNAUTHENTICATED")
			return
		}
		secret, err := base64.RawURLEncoding.DecodeString(parts[1])
		if err != nil || len(secret) != 32 || len(parts[1]) != 43 || base64.RawURLEncoding.EncodeToString(secret) != parts[1] {
			failure(w, 401, "UNAUTHENTICATED")
			return
		}
		var actor app.Principal
		if identity {
			actor, err = identityProvider.AuthenticateProbe(ctx, parts[0], secret)
		} else {
			actor, err = auth.Authenticate(ctx, parts[0], secret)
		}
		clear(secret)
		if err != nil {
			respondFailure(w, err)
			return
		}
		if identity {
			serveIdentity(w, r.WithContext(ctx), actor, identityProvider)
			return
		}
		if feed {
			serveFeed(w, r.WithContext(ctx), actor, feeds[0])
			return
		}
		if feedAck {
			serveFeedReceipt(w, r.WithContext(ctx), actor, feeds[0])
			return
		}
		if snapshotRoute != 0 {
			serveSnapshot(w, r.WithContext(ctx), actor, snapshots, snapshotRoute, partsPath)
			return
		}
		if status {
			reader, ok := receiver.(Inspecting)
			if !ok || r.ContentLength > 0 || len(r.TransferEncoding) > 0 {
				failure(w, 400, "INVALID_REQUEST")
				return
			}
			ack, err := reader.Inspect(ctx, actor, partsPath[4], partsPath[5])
			if err != nil {
				respondFailure(w, err)
				return
			}
			_ = json.NewEncoder(w).Encode(ack)
			return
		}
		media, params, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
		if len(r.Header.Values("Content-Type")) != 1 || len(r.Header.Values("Content-Encoding")) > 1 || err != nil || media != "application/json" || (len(params) > 0 && (len(params) != 1 || params["charset"] == "")) || (params["charset"] != "" && !strings.EqualFold(params["charset"], "utf-8")) || r.Header.Get("Content-Encoding") != "" {
			failure(w, 415, "UNSUPPORTED_CONTENT_TYPE")
			return
		}
		r.Body = http.MaxBytesReader(w, r.Body, MaxBodyBytes)
		data, err := io.ReadAll(r.Body)
		if err != nil {
			var oversized *http.MaxBytesError
			if errors.As(err, &oversized) {
				failure(w, 413, "GROUP_TOO_LARGE")
			} else {
				failure(w, 400, "INVALID_GROUP")
			}
			return
		}
		group, err := decodeGroup(data)
		if err != nil {
			failure(w, 400, "INVALID_GROUP")
			return
		}
		ack, err := receiver.Receive(ctx, actor, group)
		if err != nil {
			respondFailure(w, err)
			return
		}
		if err := ack.ValidateFor(group); err != nil {
			failure(w, 503, "RECEIVER_UNAVAILABLE")
			return
		}
		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(ack)
	})
}

// respondFailure maps only allowlisted categories and never prints raw adapter errors.
func respondFailure(w http.ResponseWriter, err error) {
	var safe *app.Failure
	if errors.As(err, &safe) {
		switch safe.Code {
		case "UNAUTHENTICATED":
			failure(w, 401, safe.Code)
			return
		case "FORBIDDEN":
			failure(w, 403, safe.Code)
			return
		case "IDENTITY_CONFLICT":
			failure(w, 409, safe.Code)
			return
		case "INVALID_GROUP":
			failure(w, 400, safe.Code)
			return
		case "INVALID_REQUEST", "INVALID_CURSOR":
			failure(w, 400, safe.Code)
			return
		case "SUBSCRIPTION_CHANGED", "SNAPSHOT_REQUIRED", "FEED_INTEGRITY_ERROR":
			failure(w, 409, safe.Code)
			return
		case "NOT_FOUND":
			failure(w, 404, safe.Code)
			return
		case "RECEIVER_PAUSED":
			w.Header().Set("Retry-After", "1")
			failure(w, 503, safe.Code)
			return
		}
	}
	failure(w, 503, "RECEIVER_UNAVAILABLE")
}

// failure writes a small stable error contract without source content or credential material.
func failure(w http.ResponseWriter, status int, code string) {
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(struct {
		Code string `json:"code"`
	}{code})
}

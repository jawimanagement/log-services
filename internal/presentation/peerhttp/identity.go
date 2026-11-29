package peerhttp

import (
	"context"
	"encoding/json"
	configapp "github.com/jawimanagement/log-services/internal/application/peerconfig"
	app "github.com/jawimanagement/log-services/internal/application/peersync"
	"net/http"
)

// IdentityAccess deliberately separates setup probes from ordinary enabled-peer business authorization.
type IdentityAccess interface {
	AuthenticateProbe(context.Context, string, []byte) (app.Principal, error)
	Identity(context.Context, app.Principal) (configapp.Identity, error)
}

// serveIdentity returns only local node identity and protocol metadata to a recipient-issued setup credential.
func serveIdentity(w http.ResponseWriter, r *http.Request, actor app.Principal, provider IdentityAccess) {
	if r.ContentLength > 0 || len(r.TransferEncoding) > 0 {
		failure(w, 400, "INVALID_REQUEST")
		return
	}
	result, err := provider.Identity(r.Context(), actor)
	if err != nil {
		respondFailure(w, err)
		return
	}
	_ = json.NewEncoder(w).Encode(result)
}

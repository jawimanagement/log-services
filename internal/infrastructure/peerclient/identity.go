package peerclient

import (
	"context"
	"encoding/json"
	configapp "github.com/jawimanagement/log-services/internal/application/peerconfig"
	app "github.com/jawimanagement/log-services/internal/application/peersync"
	"github.com/jawimanagement/log-services/internal/infrastructure/peerwire"
	"io"
	"mime"
	"net/http"
	"regexp"
	"strings"
)

// fingerprintPattern accepts an unavailable registry (empty) or a lowercase SHA-256 digest.
var fingerprintPattern = regexp.MustCompile(`^(|[0-9a-f]{64})$`)

// ProbeIdentity uses one fixed authenticated GET; disabled peer drafts expose no event reads or write permissions.
func (c *Client) ProbeIdentity(ctx context.Context, endpoint, token string) (configapp.Identity, error) {
	var result configapp.Identity
	u, err := c.endpoint(endpoint)
	if err != nil {
		return result, err
	}
	if !validateCredential(token) {
		return result, &app.DeliveryFailure{Code: "INVALID_PEER_CREDENTIAL", Attention: true}
	}
	u.Path = "/v1/sync/identity"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return result, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Accept", "application/json")
	response, err := c.client.Do(req)
	if err != nil {
		return result, &app.DeliveryFailure{Code: "PEER_UNREACHABLE", Waiting: true}
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return result, responseFailure(response, false)
	}
	media, params, err := mime.ParseMediaType(response.Header.Get("Content-Type"))
	if err != nil || len(response.Header.Values("Content-Type")) != 1 || media != "application/json" || response.Header.Get("Content-Encoding") != "" || (len(params) > 0 && (len(params) != 1 || !strings.EqualFold(params["charset"], "utf-8"))) {
		return result, &app.DeliveryFailure{Code: "INVALID_IDENTITY_RESPONSE"}
	}
	raw, err := io.ReadAll(io.LimitReader(response.Body, 4097))
	if err != nil || len(raw) > 4096 {
		return result, &app.DeliveryFailure{Code: "INVALID_IDENTITY_RESPONSE"}
	}
	object, err := peerwire.Object(raw, []string{"node", "protocol_version", "authority_fingerprint"}, 4096)
	if err != nil {
		return result, &app.DeliveryFailure{Code: "INVALID_IDENTITY_RESPONSE"}
	}
	if _, err := peerwire.Object(object["node"], []string{"id", "name", "capabilities"}, 3072); err != nil {
		return result, &app.DeliveryFailure{Code: "INVALID_IDENTITY_RESPONSE"}
	}
	if json.Unmarshal(raw, &result) != nil || result.Node.Validate() != nil || len(result.Node.Name) > 100 || !fingerprintPattern.MatchString(result.AuthorityFingerprint) {
		return result, &app.DeliveryFailure{Code: "INVALID_IDENTITY_RESPONSE"}
	}
	return result, nil
}

var _ configapp.Probe = (*Client)(nil)

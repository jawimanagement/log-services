package peerclient

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"mime"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	app "github.com/jawimanagement/log-services/internal/application/peersync"
	domain "github.com/jawimanagement/log-services/internal/domain/peersync"
	"github.com/jawimanagement/log-services/internal/infrastructure/peerwire"
)

// validateCredential admits only canonical recipient-issued bearer material before creating any request header.
func validateCredential(token string) bool {
	if !tokenPattern.MatchString(token) {
		return false
	}
	part := strings.Split(token, ".")[1]
	secret, err := base64.RawURLEncoding.DecodeString(part)
	valid := err == nil && len(secret) == 32 && base64.RawURLEncoding.EncodeToString(secret) == part
	clear(secret)
	return valid
}

// requireCloudTLS permits plaintext only for explicit loopback development, never for a public cloud destination.
func requireCloudTLS(target *url.URL) error {
	ip := net.ParseIP(target.Hostname())
	if target.Scheme != "https" && target.Hostname() != "localhost" && (ip == nil || !ip.IsLoopback()) {
		return &app.DeliveryFailure{Code: "CLOUD_TLS_REQUIRED", Attention: true}
	}
	return nil
}

// feedExchange shares the bounded transport but keeps page/receipt limits separate from group acknowledgments.
func (c *Client) feedExchange(ctx context.Context, target app.Connection, method, path string, query url.Values, body []byte, maximum int) ([]byte, error) {
	return c.exchangeStatus(ctx, target, method, path, query, body, maximum, http.StatusOK)
}

// exchangeStatus retains identical transport limits for accepted asynchronous snapshots and normal feed replies.
func (c *Client) exchangeStatus(ctx context.Context, target app.Connection, method, path string, query url.Values, body []byte, maximum, expected int) ([]byte, error) {
	u, err := c.endpoint(target.Endpoint)
	if err != nil {
		return nil, err
	}
	if err := requireCloudTLS(u); err != nil {
		return nil, err
	}
	if !validateCredential(target.Credential) {
		return nil, &app.DeliveryFailure{Code: "INVALID_PEER_CREDENTIAL", Attention: true}
	}
	u.Path = path
	u.RawQuery = query.Encode()
	request, err := http.NewRequestWithContext(ctx, method, u.String(), bytes.NewReader(body))
	if err != nil {
		return nil, &app.DeliveryFailure{Code: "INVALID_PEER_ENDPOINT", Attention: true}
	}
	request.Header.Set("Authorization", "Bearer "+target.Credential)
	request.Header.Set("Accept", "application/json")
	if method == http.MethodPost {
		request.Header.Set("Content-Type", "application/json")
	}
	response, err := c.client.Do(request)
	if err != nil {
		return nil, &app.DeliveryFailure{Code: "PEER_UNREACHABLE", Waiting: true}
	}
	defer response.Body.Close()
	if response.StatusCode != expected {
		if response.StatusCode == 409 {
			data, _ := io.ReadAll(io.LimitReader(response.Body, 4097))
			var failure struct {
				Code string `json:"code"`
			}
			if len(data) <= 4096 && json.Unmarshal(data, &failure) == nil && (failure.Code == "SNAPSHOT_REQUIRED" || failure.Code == "SUBSCRIPTION_CHANGED" || failure.Code == "FEED_INTEGRITY_ERROR") {
				return nil, &app.DeliveryFailure{Code: failure.Code, Attention: true}
			}
			return nil, &app.DeliveryFailure{Code: "FEED_SUBSCRIPTION_REJECTED", Attention: true}
		}
		return nil, responseFailure(response, false)
	}
	media, params, err := mime.ParseMediaType(response.Header.Get("Content-Type"))
	if err != nil || len(response.Header.Values("Content-Type")) != 1 || media != "application/json" || response.Header.Get("Content-Encoding") != "" || (len(params) > 0 && (len(params) != 1 || !strings.EqualFold(params["charset"], "utf-8"))) {
		return nil, &app.DeliveryFailure{Code: "INVALID_FEED_RESPONSE"}
	}
	data, err := io.ReadAll(io.LimitReader(response.Body, int64(maximum)+1))
	if err != nil || len(data) > maximum {
		return nil, &app.DeliveryFailure{Code: "INVALID_FEED_RESPONSE"}
	}
	return data, nil
}

// ReadFeed downloads one complete bounded page using the last locally durable reception cursor.
func (c *Client) ReadFeed(ctx context.Context, target app.Connection, cursor domain.Cursor) (domain.FeedPage, error) {
	var page domain.FeedPage
	if _, err := cursor.PositionValue(); err != nil {
		return page, &app.DeliveryFailure{Code: "INVALID_FEED_CURSOR", Attention: true}
	}
	query := url.Values{"subscription_id": {cursor.SubscriptionID}, "generation": {strconv.FormatUint(cursor.Generation, 10)}, "after": {cursor.Position}, "groups": {strconv.Itoa(domain.MaxFeedGroups)}, "bytes": {strconv.Itoa(domain.MaxFeedBytes)}, "wait": {"4"}}
	data, err := c.feedExchange(ctx, target, http.MethodGet, "/v1/sync/feed", query, nil, domain.MaxFeedBytes)
	if err != nil {
		return page, err
	}
	page, err = peerwire.DecodePage(data)
	if err != nil || page.ValidateAfter(cursor, domain.MaxFeedGroups, domain.MaxFeedBytes) != nil {
		return domain.FeedPage{}, &app.DeliveryFailure{Code: "INVALID_FEED_PAGE"}
	}
	return page, nil
}

// AcknowledgeFeed confirms both persisted watermarks and rejects a response for another cursor/generation.
func (c *Client) AcknowledgeFeed(ctx context.Context, target app.Connection, receipt domain.FeedReceipt) (domain.FeedReceipt, error) {
	if receipt.Validate() != nil {
		return receipt, &app.DeliveryFailure{Code: "INVALID_FEED_RECEIPT", Attention: true}
	}
	body, _ := json.Marshal(receipt)
	data, err := c.feedExchange(ctx, target, http.MethodPost, "/v1/sync/feed/acknowledge", nil, body, 4096)
	if err != nil {
		return domain.FeedReceipt{}, err
	}
	actual, err := peerwire.DecodeReceipt(data)
	if err != nil || actual != receipt {
		return domain.FeedReceipt{}, &app.DeliveryFailure{Code: "INVALID_FEED_RECEIPT"}
	}
	return actual, nil
}

var _ app.PullTransport = (*Client)(nil)

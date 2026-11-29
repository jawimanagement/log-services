// Package peerclient owns bounded authenticated HTTP exchange with explicitly configured synchronization peers.
package peerclient

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	app "github.com/jawimanagement/log-services/internal/application/peersync"
	domain "github.com/jawimanagement/log-services/internal/domain/peersync"
)

var tokenPattern = regexp.MustCompile(`^[0-7][0-9A-HJKMNP-TV-Z]{25}\.[A-Za-z0-9_-]{43}$`)

// Client reuses one bounded transport; its configuration is immutable until Close.
type Client struct {
	client    *http.Client
	transport *http.Transport
	allowHTTP bool
}

// New verifies TLS normally, disables ambient proxies/redirects, and requires an explicit LAN HTTP opt-in.
func New(allowHTTP bool) *Client {
	transport := &http.Transport{
		Proxy: nil, DialContext: (&net.Dialer{Timeout: 3 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12}, TLSHandshakeTimeout: 3 * time.Second,
		ResponseHeaderTimeout: 6 * time.Second, ExpectContinueTimeout: time.Second,
		IdleConnTimeout: 30 * time.Second, MaxIdleConns: 4, MaxIdleConnsPerHost: 1, MaxConnsPerHost: 1,
		MaxResponseHeaderBytes: 8192, DisableCompression: true,
	}
	return &Client{transport: transport, allowHTTP: allowHTTP,
		client: &http.Client{Transport: transport, Timeout: 8 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}
}

// Close releases idle connections after the sender loop has stopped admitting work.
func (c *Client) Close() { c.transport.CloseIdleConnections() }

// endpoint fixes the protocol path and refuses URL credentials, queries, fragments and implicit HTTPS downgrades.
func (c *Client) endpoint(raw string) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || u.Opaque != "" || (u.Path != "" && u.Path != "/") || u.RawPath != "" {
		return nil, &app.DeliveryFailure{Code: "INVALID_PEER_ENDPOINT", Attention: true}
	}
	if u.Scheme != "https" && (u.Scheme != "http" || !c.allowHTTP) {
		return nil, &app.DeliveryFailure{Code: "PEER_TLS_REQUIRED", Attention: true}
	}
	if port := u.Port(); port != "" {
		number, err := strconv.Atoi(port)
		if err != nil || number < 1 || number > 65535 {
			return nil, &app.DeliveryFailure{Code: "INVALID_PEER_ENDPOINT", Attention: true}
		}
	}
	u.Path = "/v1/sync/groups"
	return u, nil
}

// Exchange sends an entire original group or reads its receipt; arbitrary remote content never enters logs.
func (c *Client) Exchange(ctx context.Context, target app.Connection, group domain.Group, poll bool) (domain.Acknowledgment, error) {
	var ack domain.Acknowledgment
	if err := app.ValidateIncoming(group); err != nil {
		return ack, &app.DeliveryFailure{Code: "INVALID_STORED_GROUP", Attention: true}
	}
	u, err := c.endpoint(target.Endpoint)
	if err != nil {
		return ack, err
	}
	if target.RequireTLS {
		if err := requireCloudTLS(u); err != nil {
			return ack, err
		}
	}
	if !tokenPattern.MatchString(target.Credential) {
		return ack, &app.DeliveryFailure{Code: "INVALID_PEER_CREDENTIAL", Attention: true}
	}
	secretPart := strings.Split(target.Credential, ".")[1]
	secret, err := base64.RawURLEncoding.DecodeString(secretPart)
	if err != nil || len(secret) != 32 || base64.RawURLEncoding.EncodeToString(secret) != secretPart {
		return ack, &app.DeliveryFailure{Code: "INVALID_PEER_CREDENTIAL", Attention: true}
	}
	clear(secret)
	method := http.MethodPost
	var body []byte
	if poll {
		method = http.MethodGet
		u.Path += "/" + group.OriginNodeID + "/" + group.ID
	} else {
		body, err = json.Marshal(group)
		if err != nil {
			return ack, &app.DeliveryFailure{Code: "INVALID_STORED_GROUP", Attention: true}
		}
	}
	request, err := http.NewRequestWithContext(ctx, method, u.String(), bytes.NewReader(body))
	if err != nil {
		return ack, &app.DeliveryFailure{Code: "INVALID_PEER_ENDPOINT", Attention: true}
	}
	request.Header.Set("Authorization", "Bearer "+target.Credential)
	request.Header.Set("Accept", "application/json")
	if !poll {
		request.Header.Set("Content-Type", "application/json")
	}
	response, err := c.client.Do(request)
	if err != nil {
		return ack, &app.DeliveryFailure{Code: "PEER_UNREACHABLE", Waiting: true}
	}
	defer response.Body.Close()
	expectedStatus := http.StatusAccepted
	if poll {
		expectedStatus = http.StatusOK
	}
	if response.StatusCode != expectedStatus {
		return ack, responseFailure(response, poll)
	}
	media, params, err := mime.ParseMediaType(response.Header.Get("Content-Type"))
	if err != nil || media != "application/json" || response.Header.Get("Content-Encoding") != "" ||
		(len(params) > 0 && (len(params) != 1 || !strings.EqualFold(params["charset"], "utf-8"))) {
		return ack, &app.DeliveryFailure{Code: "INVALID_ACKNOWLEDGMENT"}
	}
	data, err := io.ReadAll(io.LimitReader(response.Body, 4097))
	if err != nil || len(data) > 4096 {
		return ack, &app.DeliveryFailure{Code: "INVALID_ACKNOWLEDGMENT"}
	}
	if err := decodeAcknowledgment(data, &ack); err != nil || ack.ValidateFor(group) != nil {
		return domain.Acknowledgment{}, &app.DeliveryFailure{Code: "INVALID_ACKNOWLEDGMENT"}
	}
	return ack, nil
}

// responseFailure treats availability/backpressure as waiting and configuration rejection as operator attention.
func responseFailure(response *http.Response, poll bool) error {
	status := response.StatusCode
	if status == 408 || status == 425 || status == 429 || status >= 500 {
		var delay time.Duration
		if seconds, err := strconv.ParseUint(response.Header.Get("Retry-After"), 10, 32); err == nil {
			delay = time.Duration(min(seconds, 300)) * time.Second
		} else if date, err := http.ParseTime(response.Header.Get("Retry-After")); err == nil {
			delay = min(300*time.Second, max(0, time.Until(date)))
		}
		return &app.DeliveryFailure{Code: "PEER_UNAVAILABLE", Waiting: true, RetryAfter: delay}
	}
	if status == 401 || status == 403 {
		return &app.DeliveryFailure{Code: "PEER_AUTHORIZATION_REJECTED", Attention: true}
	}
	if status == 409 {
		return &app.DeliveryFailure{Code: "PEER_IDENTITY_CONFLICT", Attention: true}
	}
	if poll && status == 404 {
		return &app.DeliveryFailure{Code: "REMOTE_RECEIPT_MISSING", Attention: true}
	}
	if status >= 300 && status < 500 {
		return &app.DeliveryFailure{Code: "PEER_REQUEST_REJECTED", Attention: true}
	}
	return &app.DeliveryFailure{Code: "INVALID_ACKNOWLEDGMENT"}
}

// decodeAcknowledgment rejects duplicate, unknown, case-mismatched and trailing fields before typed decoding.
func decodeAcknowledgment(data []byte, ack *domain.Acknowledgment) error {
	decoder := json.NewDecoder(bytes.NewReader(data))
	start, err := decoder.Token()
	if err != nil || start != json.Delim('{') {
		return errors.New("invalid acknowledgment")
	}
	seen := map[string]bool{}
	for decoder.More() {
		key, err := decoder.Token()
		if err != nil {
			return err
		}
		name, ok := key.(string)
		if !ok || seen[name] || (name != "origin_node_id" && name != "group_id" && name != "digest" && name != "state" && name != "error_code") {
			return errors.New("unexpected acknowledgment field")
		}
		seen[name] = true
		var value string
		if err := decoder.Decode(&value); err != nil || len(value) > 128 {
			return errors.New("invalid acknowledgment value")
		}
	}
	if end, err := decoder.Token(); err != nil || end != json.Delim('}') {
		return errors.New("invalid acknowledgment ending")
	}
	if _, err := decoder.Token(); err != io.EOF || len(seen) < 4 {
		return errors.New("invalid acknowledgment fields")
	}
	if err := json.Unmarshal(data, ack); err != nil {
		return err
	}
	// Remote diagnostic strings are not trusted for persistence or presentation.
	ack.ErrorCode = ""
	return nil
}

var _ app.PeerTransport = (*Client)(nil)

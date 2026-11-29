package peerhttp

import (
	"encoding/json"
	"io"
	"mime"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	app "github.com/jawimanagement/log-services/internal/application/peersync"
	domain "github.com/jawimanagement/log-services/internal/domain/peersync"
	"github.com/jawimanagement/log-services/internal/infrastructure/peerwire"
)

// CloudFeed selects only read and monotonic acknowledgment behavior from cloud storage.
type CloudFeed interface {
	app.Feed
	app.FeedAcknowledgments
}

// parseFeedRequest accepts a bounded exact query; cursors cannot smuggle another generation or implicit wildcard.
func parseFeedRequest(raw string) (domain.Cursor, app.PageLimit, int, error) {
	var cursor domain.Cursor
	limit := app.PageLimit{}
	if len(raw) > 1024 {
		return cursor, limit, 0, &app.Failure{Code: "INVALID_REQUEST"}
	}
	values, err := url.ParseQuery(raw)
	if err != nil || len(values) != 6 {
		return cursor, limit, 0, &app.Failure{Code: "INVALID_REQUEST"}
	}
	keys := []string{"subscription_id", "generation", "after", "groups", "bytes", "wait"}
	for _, key := range keys {
		if len(values[key]) != 1 {
			return cursor, limit, 0, &app.Failure{Code: "INVALID_REQUEST"}
		}
	}
	cursor.SubscriptionID = values.Get("subscription_id")
	cursor.Position = values.Get("after")
	generation, err := strconv.ParseUint(values.Get("generation"), 10, 64)
	if err != nil || strconv.FormatUint(generation, 10) != values.Get("generation") {
		return cursor, limit, 0, &app.Failure{Code: "INVALID_REQUEST"}
	}
	cursor.Generation = generation
	groups, groupErr := strconv.Atoi(values.Get("groups"))
	bytes, bytesErr := strconv.Atoi(values.Get("bytes"))
	wait, waitErr := strconv.Atoi(values.Get("wait"))
	if _, err := cursor.PositionValue(); err != nil || groupErr != nil || bytesErr != nil || waitErr != nil || groups < 1 || groups > domain.MaxFeedGroups || bytes < domain.MaxGroupBytes+4096 || bytes > domain.MaxFeedBytes || wait < 0 || wait > 4 || strconv.Itoa(groups) != values.Get("groups") || strconv.Itoa(bytes) != values.Get("bytes") || strconv.Itoa(wait) != values.Get("wait") {
		return cursor, limit, 0, &app.Failure{Code: "INVALID_REQUEST"}
	}
	return cursor, app.PageLimit{Groups: groups, Bytes: bytes}, wait, nil
}

// serveFeed bounds long polling without holding database connections or authorization locks while waiting.
func serveFeed(w http.ResponseWriter, r *http.Request, actor app.Principal, cloud CloudFeed) {
	if r.ContentLength > 0 || len(r.TransferEncoding) > 0 {
		failure(w, 400, "INVALID_REQUEST")
		return
	}
	cursor, limit, wait, err := parseFeedRequest(r.URL.RawQuery)
	if err != nil {
		respondFailure(w, err)
		return
	}
	deadline := time.NewTimer(time.Duration(wait) * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		page, err := cloud.Read(r.Context(), actor, cursor, limit)
		if err != nil {
			respondFailure(w, err)
			return
		}
		if page.ValidateAfter(cursor, limit.Groups, limit.Bytes) != nil {
			failure(w, 503, "RECEIVER_UNAVAILABLE")
			return
		}
		if len(page.Groups) > 0 || page.SnapshotRequired || wait == 0 {
			_ = json.NewEncoder(w).Encode(page)
			return
		}
		select {
		case <-r.Context().Done():
			return
		case <-deadline.C:
			wait = 0 // Recheck authorization and page validity once more at the response boundary.
		case <-ticker.C:
		}
	}
}

// serveFeedReceipt admits one strict small receipt and never accepts business data on the acknowledgment route.
func serveFeedReceipt(w http.ResponseWriter, r *http.Request, actor app.Principal, cloud CloudFeed) {
	media, params, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || len(r.Header.Values("Content-Type")) != 1 || len(r.Header.Values("Content-Encoding")) > 1 || media != "application/json" || r.Header.Get("Content-Encoding") != "" || (len(params) > 0 && (len(params) != 1 || !strings.EqualFold(params["charset"], "utf-8"))) {
		failure(w, 415, "UNSUPPORTED_CONTENT_TYPE")
		return
	}
	data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 4096))
	if err != nil {
		failure(w, 400, "INVALID_REQUEST")
		return
	}
	receipt, err := peerwire.DecodeReceipt(data)
	if err != nil {
		failure(w, 400, "INVALID_CURSOR")
		return
	}
	result, err := cloud.AcknowledgeFeed(r.Context(), actor, receipt)
	if err != nil {
		respondFailure(w, err)
		return
	}
	_ = json.NewEncoder(w).Encode(result)
}

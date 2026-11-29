package peerhttp

import (
	"encoding/json"
	"io"
	"mime"
	"net/http"
	"strconv"
	"strings"

	app "github.com/jawimanagement/log-services/internal/application/peersync"
	"github.com/jawimanagement/log-services/internal/infrastructure/peerwire"
)

// snapshotRouteKind recognizes exact routes before authentication without accepting arbitrary path segments.
func snapshotRouteKind(parts []string, enabled bool) int {
	if !enabled || len(parts) < 4 || strings.Join(parts[:4], "/") != "/v1/sync/snapshot" {
		return 0
	}
	if len(parts) == 4 {
		return 1
	}
	if len(parts) == 5 && parts[4] == "confirm" {
		return 4
	}
	if len(parts) == 5 && credentialID.MatchString(parts[4]) {
		return 2
	}
	if len(parts) == 7 && credentialID.MatchString(parts[4]) && parts[5] == "page" {
		index, err := strconv.Atoi(parts[6])
		if err == nil && index >= 0 && index < 128 && strconv.Itoa(index) == parts[6] {
			return 3
		}
	}
	return 0
}

// snapshotBody bounds the strict JSON request envelope; snapshot pages are never uploaded to this endpoint.
func snapshotBody(w http.ResponseWriter, r *http.Request) ([]byte, bool) {
	media, params, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || len(r.Header.Values("Content-Type")) != 1 || len(r.Header.Values("Content-Encoding")) > 1 || r.Header.Get("Content-Encoding") != "" || media != "application/json" || (len(params) > 0 && (len(params) != 1 || !strings.EqualFold(params["charset"], "utf-8"))) {
		failure(w, 415, "UNSUPPORTED_CONTENT_TYPE")
		return nil, false
	}
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 4096))
	if err != nil {
		failure(w, 400, "INVALID_REQUEST")
		return nil, false
	}
	return raw, true
}

// serveSnapshot delegates authorization/storage to the use case after complete protocol validation.
func serveSnapshot(w http.ResponseWriter, r *http.Request, actor app.Principal, provider app.Snapshots, kind int, parts []string) {
	if kind == 2 || kind == 3 {
		if r.ContentLength > 0 || len(r.TransferEncoding) > 0 {
			failure(w, 400, "INVALID_REQUEST")
			return
		}
		if kind == 2 {
			status, err := provider.ReadSnapshot(r.Context(), actor, parts[4])
			if err != nil {
				respondFailure(w, err)
				return
			}
			_ = json.NewEncoder(w).Encode(status)
			return
		}
		index, _ := strconv.Atoi(parts[6])
		page, err := provider.ReadSnapshotPage(r.Context(), actor, parts[4], index)
		if err != nil {
			respondFailure(w, err)
			return
		}
		_ = json.NewEncoder(w).Encode(page)
		return
	}
	raw, ok := snapshotBody(w, r)
	if !ok {
		return
	}
	if kind == 1 {
		request, err := peerwire.DecodeSnapshotRequest(raw)
		if err != nil {
			failure(w, 400, "INVALID_REQUEST")
			return
		}
		status, err := provider.RequestSnapshot(r.Context(), actor, request)
		if err != nil {
			respondFailure(w, err)
			return
		}
		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(status)
		return
	}
	receipt, err := peerwire.DecodeSnapshotReceipt(raw)
	if err != nil {
		failure(w, 400, "INVALID_REQUEST")
		return
	}
	result, err := provider.ConfirmSnapshot(r.Context(), actor, receipt)
	if err != nil {
		respondFailure(w, err)
		return
	}
	_ = json.NewEncoder(w).Encode(result)
}

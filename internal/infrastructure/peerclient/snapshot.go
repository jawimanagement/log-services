package peerclient

import (
	"context"
	"encoding/json"
	"net/http"
	"strconv"

	app "github.com/jawimanagement/log-services/internal/application/peersync"
	domain "github.com/jawimanagement/log-services/internal/domain/peersync"
	"github.com/jawimanagement/log-services/internal/infrastructure/peerwire"
)

// snapshotID rejects invalid path segments before URL construction.
func snapshotID(id string) bool {
	_, err := (domain.Cursor{SubscriptionID: id, Generation: 1, Position: "0"}).PositionValue()
	return err == nil
}

// RequestSnapshot returns queued build state; a lost response can be retried using the same request ID.
func (c *Client) RequestSnapshot(ctx context.Context, target app.Connection, request domain.SnapshotRequest) (domain.SnapshotStatus, error) {
	if !snapshotID(request.RequestID) {
		return domain.SnapshotStatus{}, &app.DeliveryFailure{Code: "INVALID_SNAPSHOT_REQUEST", Attention: true}
	}
	body, _ := json.Marshal(request)
	raw, err := c.exchangeStatus(ctx, target, http.MethodPost, "/v1/sync/snapshot", nil, body, 65536, http.StatusAccepted)
	if err != nil {
		return domain.SnapshotStatus{}, err
	}
	return decodeSnapshotStatus(raw, request.RequestID)
}

// ReadSnapshot polls one recipient-bound artifact without downloading business rows prematurely.
func (c *Client) ReadSnapshot(ctx context.Context, target app.Connection, id string) (domain.SnapshotStatus, error) {
	if !snapshotID(id) {
		return domain.SnapshotStatus{}, &app.DeliveryFailure{Code: "INVALID_SNAPSHOT_REQUEST", Attention: true}
	}
	raw, err := c.feedExchange(ctx, target, http.MethodGet, "/v1/sync/snapshot/"+id, nil, nil, 65536)
	if err != nil {
		return domain.SnapshotStatus{}, err
	}
	return decodeSnapshotStatus(raw, id)
}

// decodeSnapshotStatus keeps protocol errors bounded and excludes provider-supplied free-text diagnostics.
func decodeSnapshotStatus(raw []byte, id string) (domain.SnapshotStatus, error) {
	value, err := peerwire.DecodeSnapshotStatus(raw)
	if err != nil || value.ID != id {
		return domain.SnapshotStatus{}, &app.DeliveryFailure{Code: "INVALID_SNAPSHOT_RESPONSE"}
	}
	return value, nil
}

// ReadSnapshotPage bounds each transfer independently; the ledger verifies its digest against the frozen manifest.
func (c *Client) ReadSnapshotPage(ctx context.Context, target app.Connection, id string, index int) (domain.SnapshotPage, error) {
	if !snapshotID(id) || index < 0 || index >= domain.MaxSnapshotPages {
		return domain.SnapshotPage{}, &app.DeliveryFailure{Code: "INVALID_SNAPSHOT_REQUEST", Attention: true}
	}
	raw, err := c.feedExchange(ctx, target, http.MethodGet, "/v1/sync/snapshot/"+id+"/page/"+strconv.Itoa(index), nil, nil, domain.MaxSnapshotPageBytes)
	if err != nil {
		return domain.SnapshotPage{}, err
	}
	value, err := peerwire.DecodeSnapshotPage(raw)
	if err != nil || value.SnapshotID != id || value.Index != index {
		return domain.SnapshotPage{}, &app.DeliveryFailure{Code: "INVALID_SNAPSHOT_PAGE"}
	}
	return value, nil
}

// ConfirmSnapshot can be replayed after an ambiguous acknowledgment without repeating scoring effects.
func (c *Client) ConfirmSnapshot(ctx context.Context, target app.Connection, receipt domain.SnapshotReceipt) (domain.SnapshotReceipt, error) {
	body, _ := json.Marshal(receipt)
	raw, err := c.feedExchange(ctx, target, http.MethodPost, "/v1/sync/snapshot/confirm", nil, body, 4096)
	if err != nil {
		return domain.SnapshotReceipt{}, err
	}
	actual, err := peerwire.DecodeSnapshotReceipt(raw)
	if err != nil || actual != receipt {
		return domain.SnapshotReceipt{}, &app.DeliveryFailure{Code: "INVALID_SNAPSHOT_RECEIPT"}
	}
	return actual, nil
}

var _ app.SnapshotTransport = (*Client)(nil)

package peerwire

import (
	"encoding/json"
	"testing"

	domain "github.com/jawimanagement/log-services/internal/domain/peersync"
)

// TestSnapshotWireRejectsAmbiguity checks duplicate names, case aliases, null receipts and trailing objects.
func TestSnapshotWireRejectsAmbiguity(t *testing.T) {
	request := domain.SnapshotRequest{RequestID: "01M80TQZZWD6H6T8Q3KF7XHY32", Cursor: domain.Cursor{SubscriptionID: "01M80TQZZWD6H6T8Q3KF7XHY33", Generation: 1, Position: "0"}}
	raw, _ := json.Marshal(request)
	if _, err := DecodeSnapshotRequest(raw); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{`{"request_id":"x","request_id":"y","cursor":{}}`, `{"Request_ID":"x","cursor":{}}`, string(raw) + ` {}`, `{"snapshot_id":"x","digest":"a","cursor":null}`} {
		if _, err := DecodeSnapshotRequest([]byte(bad)); err == nil {
			t.Fatalf("ambiguous request accepted: %s", bad)
		}
	}
	status := domain.SnapshotStatus{ID: request.RequestID, State: "building"}
	raw, _ = json.Marshal(status)
	if _, err := DecodeSnapshotStatus(raw); err != nil {
		t.Fatal("queued nullable manifest rejected", err)
	}
}

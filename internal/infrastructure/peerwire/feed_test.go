package peerwire

import (
	"encoding/json"
	"strings"
	"testing"

	domain "github.com/jawimanagement/log-services/internal/domain/peersync"
)

// TestFeedWireRejectsAmbiguousMetadata prevents malformed pages/receipts from reaching storage adapters.
func TestFeedWireRejectsAmbiguousMetadata(t *testing.T) {
	cursor := `{"subscription_id":"01M80TQZZWD6H6T8Q3KF7XHY30","generation":1,"position":"0"}`
	page := `{"groups":[],"next":` + cursor + `,"snapshot_required":false}`
	if _, err := DecodePage([]byte(page)); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{
		strings.Replace(page, `"snapshot_required":false`, `"snapshot_required":false,"snapshot_required":true`, 1),
		strings.Replace(page, `"generation":1`, `"generation":1,"generation":2`, 1),
		strings.Replace(page, `"next"`, `"Next"`, 1),
		strings.Replace(page, `"groups":[]`, `"groups":null`, 1),
		strings.Replace(page, `"snapshot_required":false`, `"snapshot_required":null`, 1),
		page + `{}`,
	} {
		if _, err := DecodePage([]byte(bad)); err == nil {
			t.Fatal("ambiguous page accepted")
		}
	}
	receipt := domain.FeedReceipt{Received: domain.Cursor{SubscriptionID: "01M80TQZZWD6H6T8Q3KF7XHY30", Generation: 1, Position: "1"}, Applied: domain.Cursor{SubscriptionID: "01M80TQZZWD6H6T8Q3KF7XHY30", Generation: 1, Position: "0"}}
	raw, _ := json.Marshal(receipt)
	if actual, err := DecodeReceipt(raw); err != nil || actual != receipt {
		t.Fatal("valid receipt did not round trip")
	}
	if _, err := DecodeReceipt(append(raw, []byte("{}")...)); err == nil {
		t.Fatal("receipt accepted trailing data")
	}
}

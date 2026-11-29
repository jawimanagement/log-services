package postgres

import (
	"context"
	"encoding/json"
	"sort"

	"github.com/jackc/pgx/v5"
)

// peerChangeChannel is the scoring-database channel the backend listens on to refresh open screens.
const peerChangeChannel = "log_service_peer_changes"

// notifyPeerChange queues a metadata-only notification inside the scoring transaction. PostgreSQL delivers
// it only if that transaction commits, so screens never refresh for rolled-back work. Row contents, owners
// and identities other than the event ID are never included.
func notifyPeerChange(ctx context.Context, tx pgx.Tx, events map[string]bool, kinds map[string]bool) error {
	if len(kinds) == 0 {
		return nil
	}
	payload := struct {
		Events []string `json:"events"`
		Kinds  []string `json:"kinds"`
	}{Events: sortedKeys(events), Kinds: sortedKeys(kinds)}
	raw, err := json.Marshal(payload)
	if err != nil || len(raw) > 7000 {
		// An oversized payload degrades to a full refresh signal rather than failing the application.
		raw = []byte(`{"events":[],"kinds":["*"]}`)
	}
	_, err = tx.Exec(ctx, "SELECT pg_notify($1,$2)", peerChangeChannel, string(raw))
	return err
}

// sortedKeys returns set members in a stable order for deterministic payloads.
func sortedKeys(set map[string]bool) []string {
	keys := make([]string, 0, len(set))
	for key := range set {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

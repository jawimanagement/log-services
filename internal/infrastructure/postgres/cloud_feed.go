package postgres

import (
	"context"
	"encoding/json"
	"strconv"

	app "github.com/jawimanagement/log-services/internal/application/peersync"
	domain "github.com/jawimanagement/log-services/internal/domain/peersync"
)

// Read returns only committed, contiguous, locally applied groups within the current generation and byte budget.
func (s *Store) Read(ctx context.Context, actor app.Principal, cursor domain.Cursor, limit app.PageLimit) (domain.FeedPage, error) {
	page := domain.FeedPage{Groups: []domain.Group{}, Next: cursor}
	position, err := cursor.PositionValue()
	if err != nil || limit.Groups < 1 || limit.Groups > domain.MaxFeedGroups || limit.Bytes < domain.MaxGroupBytes+4096 || limit.Bytes > domain.MaxFeedBytes {
		return page, &app.Failure{Code: "INVALID_REQUEST"}
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return page, err
	}
	defer rollback(tx)
	if _, err := tx.Exec(ctx, "SET LOCAL lock_timeout='2s'"); err != nil {
		return page, err
	}
	var enabled bool
	if err := tx.QueryRow(ctx, "SELECT enabled FROM log_service_control WHERE singleton FOR SHARE").Scan(&enabled); err != nil {
		return page, err
	}
	if !enabled {
		return page, &app.Failure{Code: "RECEIVER_PAUSED"}
	}
	authorized, err := s.authorizeSubscription(ctx, tx, actor, cursor)
	if err != nil {
		return page, err
	}
	if authorized.snapshotRequired || position < authorized.retained-1 {
		page.SnapshotRequired = true
		return page, tx.Commit(ctx)
	}
	if position >= authorized.next {
		return page, &app.Failure{Code: "INVALID_CURSOR"}
	}
	rows, err := tx.Query(ctx, `SELECT f.position,g.canonical_content,g.digest,a.state FROM log_service_peer_feed f
 JOIN log_service_peer_groups g USING(origin_node_id,group_id) JOIN log_service_peer_applications a USING(origin_node_id,group_id)
 WHERE f.subscription_id=$1 AND f.generation=$2 AND f.position>$3 ORDER BY f.position LIMIT $4`, cursor.SubscriptionID, cursor.Generation, position, limit.Groups)
	if err != nil {
		return page, err
	}
	for rows.Next() {
		var next uint64
		var raw []byte
		var group domain.Group
		var state domain.ApplicationState
		if err := rows.Scan(&next, &raw, &group.Digest, &state); err != nil {
			rows.Close()
			return page, err
		}
		if json.Unmarshal(raw, &group) != nil || app.ValidateIncoming(group) != nil || state != domain.Applied || next != position+1 {
			rows.Close()
			return page, &app.Failure{Code: "FEED_INTEGRITY_ERROR"}
		}
		if !domain.AllowsEvent(authorized.scopes, group.EventID) || !allowsOrigin(authorized.origins, group.OriginNodeID) {
			rows.Close()
			return page, &app.Failure{Code: "FORBIDDEN"}
		}
		page.Groups = append(page.Groups, group)
		page.Next.Position = strconv.FormatUint(next, 10)
		encoded, _ := json.Marshal(page)
		if len(encoded) > limit.Bytes {
			page.Groups = page.Groups[:len(page.Groups)-1]
			page.Next.Position = strconv.FormatUint(position, 10)
			break
		}
		position = next
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return page, err
	}
	if len(page.Groups) == 0 && position+1 < authorized.next {
		return page, &app.Failure{Code: "FEED_INTEGRITY_ERROR"}
	}
	if _, err := tx.Exec(ctx, "UPDATE log_service_peer_subscriptions SET issued_position=greatest(issued_position,$3) WHERE id=$1 AND generation=$2", cursor.SubscriptionID, cursor.Generation, position); err != nil {
		return page, err
	}
	if err := page.ValidateAfter(cursor, limit.Groups, limit.Bytes); err != nil {
		return page, err
	}
	return page, tx.Commit(ctx)
}

// AcknowledgeFeed persists monotonic reception/application progress without authorizing pruning or creating scoring effects.
func (s *Store) AcknowledgeFeed(ctx context.Context, actor app.Principal, receipt domain.FeedReceipt) (domain.FeedReceipt, error) {
	if receipt.Validate() != nil {
		return receipt, &app.Failure{Code: "INVALID_CURSOR"}
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return receipt, err
	}
	defer rollback(tx)
	if _, err := tx.Exec(ctx, "SET LOCAL lock_timeout='2s'"); err != nil {
		return receipt, err
	}
	authorized, err := s.authorizeSubscription(ctx, tx, actor, receipt.Received)
	if err != nil {
		return receipt, err
	}
	received, _ := receipt.Received.PositionValue()
	applied, _ := receipt.Applied.PositionValue()
	if authorized.snapshotRequired || received < authorized.retained-1 {
		return receipt, &app.Failure{Code: "SNAPSHOT_REQUIRED"}
	}
	if received > authorized.issued {
		return receipt, &app.Failure{Code: "INVALID_CURSOR"}
	}
	_, err = tx.Exec(ctx, `UPDATE log_service_peer_progress SET received_position=greatest(received_position,$3),applied_position=greatest(applied_position,$4),updated_at=clock_timestamp() WHERE subscription_id=$1 AND generation=$2`, receipt.Received.SubscriptionID, receipt.Received.Generation, received, applied)
	if err != nil {
		return receipt, err
	}
	return receipt, tx.Commit(ctx)
}

var _ app.Feed = (*Store)(nil)
var _ app.FeedAcknowledgments = (*Store)(nil)

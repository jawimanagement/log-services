package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	app "github.com/jawimanagement/log-services/internal/application/peerconfig"
)

const historyPage = 25

// ForwardingHistory returns one obligation's attempts newest first; an unknown obligation is 404.
func (s *Store) ForwardingHistory(ctx context.Context, id string, before int) (app.DeliveryAttemptPage, error) {
	page := app.DeliveryAttemptPage{Items: []app.DeliveryAttempt{}}
	if err := s.historyTarget(ctx, "SELECT 1 FROM log_service_peer_forwarding WHERE id=$1", id, "DELIVERY_NOT_FOUND"); err != nil {
		return page, err
	}
	if before == 0 {
		before = 1 << 30
	}
	rows, err := s.pool.Query(ctx, `SELECT retry_cycle*10000+attempt_number,retry_cycle,attempt_number,is_status_check,outcome,started_at,finished_at,error_code
 FROM log_service_peer_attempts WHERE forwarding_id=$1 AND retry_cycle*10000+attempt_number<$2 ORDER BY retry_cycle DESC,attempt_number DESC LIMIT $3`, id, before, historyPage+1)
	if err != nil {
		return page, err
	}
	defer rows.Close()
	for rows.Next() {
		var item app.DeliveryAttempt
		if err := rows.Scan(&item.Ordinal, &item.RetryCycle, &item.AttemptNumber, &item.StatusCheck, &item.Outcome, &item.StartedAt, &item.FinishedAt, &item.ErrorCode); err != nil {
			return page, err
		}
		page.Items = append(page.Items, item)
	}
	if len(page.Items) > historyPage {
		page.Items = page.Items[:historyPage]
		next := page.Items[historyPage-1].Ordinal
		page.NextBefore = &next
	}
	return page, rows.Err()
}

// PullHistory returns one cloud pull's claims newest first; an unknown pull is 404.
func (s *Store) PullHistory(ctx context.Context, id string, before int) (app.PullAttemptPage, error) {
	page := app.PullAttemptPage{Items: []app.PullAttempt{}}
	if err := s.historyTarget(ctx, "SELECT 1 FROM log_service_peer_pulls WHERE id=$1", id, "PULL_NOT_FOUND"); err != nil {
		return page, err
	}
	if before == 0 {
		before = 1 << 30
	}
	rows, err := s.pool.Query(ctx, `SELECT claim_number,kind,outcome,started_at,finished_at,error_code FROM log_service_peer_pull_attempts
 WHERE pull_id=$1 AND claim_number<$2 ORDER BY claim_number DESC LIMIT $3`, id, before, historyPage+1)
	if err != nil {
		return page, err
	}
	defer rows.Close()
	for rows.Next() {
		var item app.PullAttempt
		if err := rows.Scan(&item.ClaimNumber, &item.Kind, &item.Outcome, &item.StartedAt, &item.FinishedAt, &item.ErrorCode); err != nil {
			return page, err
		}
		page.Items = append(page.Items, item)
	}
	if len(page.Items) > historyPage {
		page.Items = page.Items[:historyPage]
		next := page.Items[historyPage-1].ClaimNumber
		page.NextBefore = &next
	}
	return page, rows.Err()
}

// historyTarget distinguishes a missing target from an empty history.
func (s *Store) historyTarget(ctx context.Context, query, id, code string) error {
	var found int
	err := s.pool.QueryRow(ctx, query, id).Scan(&found)
	if errors.Is(err, pgx.ErrNoRows) {
		return &app.Error{Status: 404, Code: code, Message: "History target not found"}
	}
	return err
}

var _ app.HistoryStore = (*Store)(nil)

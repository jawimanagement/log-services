package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/jackc/pgx/v5"
	"github.com/jawimanagement/log-services/internal/application/synchronization"
	"github.com/jawimanagement/log-services/internal/domain/source"
)

// Next reads the oldest visible complete source transaction from the transactional outbox.
func (s *Store) Next(ctx context.Context) (synchronization.Group, error) {
	var group synchronization.Group
	err := s.pool.QueryRow(ctx, `SELECT source_transaction FROM log_service_source_changes WHERE NOT captured ORDER BY sequence LIMIT 1`).Scan(&group.Transaction)
	if errors.Is(err, pgx.ErrNoRows) {
		return group, nil
	}
	if err != nil {
		return group, databaseError("read source outbox", err)
	}
	rows, err := s.pool.Query(ctx, `SELECT to_jsonb(l),c.row_data,c.dependencies FROM log_service_source_changes c JOIN logs l ON l.id=c.log_id WHERE c.source_transaction=$1 ORDER BY c.sequence LIMIT 5001`, group.Transaction)
	if err != nil {
		return group, databaseError("read source transaction", err)
	}
	defer rows.Close()
	total := 0
	for rows.Next() {
		var log, row, dependencies []byte
		if err := rows.Scan(&log, &row, &dependencies); err != nil {
			return group, err
		}
		total += len(log) + len(row) + len(dependencies)
		if total > 64*1024*1024 || len(group.Changes) >= 5000 {
			return group, errors.New("source transaction exceeds the supported capture size")
		}
		var audit source.AuditLog
		var nodes []synchronization.Node
		if err := json.Unmarshal(log, &audit); err != nil {
			return group, err
		}
		if err := json.Unmarshal(dependencies, &nodes); err != nil {
			return group, err
		}
		group.Changes = append(group.Changes, synchronization.Change{Log: audit, Row: row, Dependencies: nodes})
	}
	return group, rows.Err()
}

// MarkCaptured is repeatable after a committed ledger transaction and does not acknowledge delivery.
func (s *Store) MarkCaptured(ctx context.Context, group synchronization.Group) error {
	_, err := s.pool.Exec(ctx, `UPDATE log_service_source_changes SET captured=true WHERE source_transaction=$1`, group.Transaction)
	return err
}

// Acknowledge updates only successful audit records whose obligations are complete.
func (s *Store) Acknowledge(ctx context.Context, ids []string) error {
	_, err := s.pool.Exec(ctx, `UPDATE logs SET processed=true WHERE id=ANY($1) AND status='success'`, ids)
	return err
}

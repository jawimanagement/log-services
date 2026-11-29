package postgres

import (
	"context"
	"encoding/json"

	"github.com/jackc/pgx/v5"
	"github.com/jawimanagement/log-services/internal/application/integrations"
	"github.com/jawimanagement/log-services/internal/application/synchronization"
)

// Capture commits receipt membership, frozen revisions and durable River jobs together.
func (r *Runtime) Capture(ctx context.Context, group synchronization.Group) error {
	tx, err := r.store.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer rollback(tx)
	jobs := map[string]string{}
	for _, change := range group.Changes {
		audit, _ := json.Marshal(change.Log)
		nodes, _ := json.Marshal(change.Dependencies)
		rows, err := tx.Query(ctx, `SELECT d.id,d.current_revision_id FROM log_service_external_databases d JOIN log_service_database_bootstraps b ON b.database_id=d.id JOIN log_service_database_tables t ON t.revision_id=d.current_revision_id WHERE d.source_id=$1 AND d.enabled AND b.status='ready' AND b.revision_id=d.current_revision_id AND t.table_name=$2`, r.sourceID, change.Log.ReferenceTable)
		if err != nil {
			return err
		}
		destinations := map[string]string{}
		for rows.Next() {
			var id, revision string
			if err := rows.Scan(&id, &revision); err != nil {
				rows.Close()
				return err
			}
			destinations[id] = revision
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return err
		}
		status := "pending"
		var ignore *string
		var operation *string
		var schema *string
		var row interface{}
		if len(destinations) == 0 || !r.allowed(change.Log.ReferenceTable) || change.Log.ReferenceColumn != "id" {
			status = "ignored"
			reason := "unselected_table"
			ignore = &reason
		} else {
			op := "upsert"
			if len(change.Row) == 0 || string(change.Row) == "null" || change.Log.Operation == "delete" {
				op = "delete"
			} else {
				row = string(change.Row)
			}
			operation = &op
			schema = &r.source.schema
		}
		id := integrations.NewID()
		result, err := tx.Exec(ctx, `INSERT INTO log_service_log_receipts(id,source_id,log_id,source_created_at,reference_table,reference_column,reference_value,audit_snapshot,change_operation,change_schema,change_row,change_captured_at,status,ignore_reason,completed_at,source_transaction,dependencies)
 VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,CASE WHEN $9::text IS NULL THEN NULL ELSE now() END,$12,$13,CASE WHEN $12='ignored' THEN now() ELSE NULL END,$14,$15) ON CONFLICT(source_id,log_id) DO NOTHING`, id, r.sourceID, change.Log.ID, change.Log.CreatedAtUnixMS, change.Log.ReferenceTable, change.Log.ReferenceColumn, change.Log.ReferenceValue, string(audit), operation, schema, row, status, ignore, group.Transaction, string(nodes))
		if err != nil {
			return err
		}
		if result.RowsAffected() == 0 || status == "ignored" {
			continue
		}
		for database, revision := range destinations {
			_, err = tx.Exec(ctx, `INSERT INTO log_service_deliveries(id,receipt_id,database_id,revision_id)VALUES($1,$2,$3,$4)`, integrations.NewID(), id, database, revision)
			if err != nil {
				return err
			}
			jobs[database] = revision
		}
	}
	for database, revision := range jobs {
		if err := r.enqueue(ctx, tx, DeliveryArgs{DatabaseID: database, RevisionID: revision, Transaction: group.Transaction}); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}

// Acknowledgments lists only complete or intentionally ignored source records.
func (r *Runtime) Acknowledgments(ctx context.Context) ([]string, error) {
	rows, err := r.store.pool.Query(ctx, `SELECT log_id FROM log_service_log_receipts l WHERE source_id=$1 AND status IN ('completed','ignored') AND source_acknowledged_at IS NULL
 AND NOT EXISTS(SELECT 1 FROM log_service_peer_groups g JOIN log_service_peer_forwarding f ON f.origin_node_id=g.origin_node_id AND f.group_id=g.group_id WHERE g.origin_node_id=$1::text AND g.origin_transaction_id=l.source_transaction AND f.state<>'delivered')
 ORDER BY sequence LIMIT 500`, r.sourceID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	ids := []string{}
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

// MarkAcknowledged records a completed repeatable source update.
func (r *Runtime) MarkAcknowledged(ctx context.Context, ids []string) error {
	_, err := r.store.pool.Exec(ctx, `UPDATE log_service_log_receipts SET source_acknowledged_at=now() WHERE source_id=$1 AND log_id::text=ANY($2) AND status IN ('completed','ignored')`, r.sourceID, ids)
	return err
}

// rollback bounds cleanup after canceled or failed service transactions.
func rollback(tx pgx.Tx) {
	ctx, cancel := context.WithTimeout(context.Background(), cleanupTimeout)
	defer cancel()
	_ = tx.Rollback(ctx)
}

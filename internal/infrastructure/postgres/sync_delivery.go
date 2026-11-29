package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jawimanagement/log-services/internal/application/integrations"
	"github.com/jawimanagement/log-services/internal/application/synchronization"
	"github.com/riverqueue/river"
)

type pendingDelivery struct {
	ID, AttemptID, LogID, Table, Key, Operation string
	Row                                         json.RawMessage
	Dependencies                                []synchronization.Node
	Attempts, Maximum, Initial, Cap             int
	Cycle                                       int
	Sequence                                    int64
}

// deliver spends an attempt only after pause, strict destination order and lease checks pass.
func (r *Runtime) deliver(ctx context.Context, args DeliveryArgs) error {
	control, err := r.store.Control(ctx)
	if err != nil {
		return err
	}
	if !control.Enabled {
		return river.JobSnooze(3 * time.Second)
	}
	items, delay, err := r.claim(ctx, args)
	if err != nil {
		return err
	}
	if delay > 0 {
		return river.JobSnooze(delay)
	}
	if len(items) == 0 {
		return nil
	}
	failure := r.applyDelivery(ctx, args, items)
	if failure != nil {
		safe := classifyDelivery(failure)
		if err := r.finishDelivery(ctx, items, &safe); err != nil {
			return err
		}
		if !safe.Permanent && items[0].Attempts < items[0].Maximum {
			return river.JobSnooze(synchronization.RetryDelay(items[0].Attempts, items[0].Initial, items[0].Cap))
		}
		return nil
	}
	return r.finishDelivery(ctx, items, nil)
}

// claim persists attempt identities before network I/O and fences abandoned attempts by their leases.
func (r *Runtime) claim(ctx context.Context, args DeliveryArgs) ([]pendingDelivery, time.Duration, error) {
	tx, err := r.store.pool.Begin(ctx)
	if err != nil {
		return nil, 0, err
	}
	defer rollback(tx)
	rows, err := tx.Query(ctx, `SELECT d.id,d.retry_cycle,d.attempt_count,v.max_attempts,v.initial_delay_secs,v.max_delay_secs,l.log_id,l.reference_table,l.reference_value,l.change_operation,l.change_row,l.dependencies,l.sequence,d.next_attempt_at
 FROM log_service_deliveries d JOIN log_service_log_receipts l ON l.id=d.receipt_id JOIN log_service_database_revisions v ON v.id=d.revision_id
 WHERE d.database_id=$1 AND d.revision_id=$2 AND l.source_transaction=$3 AND l.source_id=$4 AND d.status IN ('queued','retry_waiting','processing') ORDER BY l.sequence FOR UPDATE OF d`, args.DatabaseID, args.RevisionID, args.Transaction, r.sourceID)
	if err != nil {
		return nil, 0, err
	}
	items := []pendingDelivery{}
	var wait time.Duration
	for rows.Next() {
		var item pendingDelivery
		var nodes []byte
		var next *time.Time
		if err := rows.Scan(&item.ID, &item.Cycle, &item.Attempts, &item.Maximum, &item.Initial, &item.Cap, &item.LogID, &item.Table, &item.Key, &item.Operation, &item.Row, &nodes, &item.Sequence, &next); err != nil {
			rows.Close()
			return nil, 0, err
		}
		if err := json.Unmarshal(nodes, &item.Dependencies); err != nil {
			rows.Close()
			return nil, 0, err
		}
		if next != nil && time.Until(*next) > wait {
			wait = time.Until(*next)
		}
		items = append(items, item)
	}
	err = rows.Err()
	rows.Close()
	if err != nil || len(items) == 0 {
		return nil, 0, err
	}
	if wait > 0 {
		return nil, wait, nil
	}
	var blocked bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM log_service_deliveries d JOIN log_service_log_receipts l ON l.id=d.receipt_id WHERE d.database_id=$1 AND d.status<>'succeeded' AND l.sequence<$2)`, args.DatabaseID, items[0].Sequence).Scan(&blocked); err != nil {
		return nil, 0, err
	}
	if blocked {
		return nil, 5 * time.Second, nil
	}
	for _, item := range items {
		if item.Attempts >= item.Maximum {
			for _, exhausted := range items {
				if _, err := tx.Exec(ctx, `UPDATE log_service_delivery_attempts SET outcome='interrupted',finished_at=now() WHERE delivery_id=$1 AND outcome='running' AND lease_expires_at<=now()`, exhausted.ID); err != nil {
					return nil, 0, err
				}
				if _, err := tx.Exec(ctx, `UPDATE log_service_deliveries SET status='needs_attention',next_attempt_at=NULL,last_error_code='ATTEMPTS_EXHAUSTED',last_error_message='Attempt budget exhausted; repair the destination and retry manually',updated_at=now() WHERE id=$1`, exhausted.ID); err != nil {
					return nil, 0, err
				}
			}
			return nil, 0, tx.Commit(ctx)
		}
	}
	for i := range items {
		item := &items[i]
		var alive bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM log_service_delivery_attempts WHERE delivery_id=$1 AND outcome='running' AND lease_expires_at>now())`, item.ID).Scan(&alive); err != nil {
			return nil, 0, err
		}
		if alive {
			return nil, 5 * time.Second, nil
		}
		if _, err := tx.Exec(ctx, `UPDATE log_service_delivery_attempts SET outcome='interrupted',finished_at=now(),error_code='WORKER_INTERRUPTED',error_message='Previous execution did not complete before its lease expired' WHERE delivery_id=$1 AND outcome='running'`, item.ID); err != nil {
			return nil, 0, err
		}
		if item.Attempts >= item.Maximum {
			if _, err := tx.Exec(ctx, `UPDATE log_service_deliveries SET status='needs_attention',next_attempt_at=NULL,last_error_code='ATTEMPTS_EXHAUSTED',last_error_message='Attempt budget exhausted; repair the destination and retry manually',updated_at=now() WHERE id=$1`, item.ID); err != nil {
				return nil, 0, err
			}
			return nil, 0, tx.Commit(ctx)
		}
		item.Attempts++
		item.AttemptID = integrations.NewID()
		if _, err := tx.Exec(ctx, `INSERT INTO log_service_delivery_attempts(id,delivery_id,retry_cycle,attempt_number,worker_id,lease_expires_at)VALUES($1,$2,$3,$4,$5,now()+interval '45 seconds')`, item.AttemptID, item.ID, item.Cycle, item.Attempts, r.workerID); err != nil {
			return nil, 0, err
		}
		if _, err := tx.Exec(ctx, `UPDATE log_service_deliveries SET status='processing',attempt_count=$2,next_attempt_at=NULL,updated_at=now() WHERE id=$1`, item.ID, item.Attempts); err != nil {
			return nil, 0, err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, 0, err
	}
	return items, 0, nil
}

// applyDelivery commits all changes and destination receipts for one source transaction together.
func (r *Runtime) applyDelivery(ctx context.Context, args DeliveryArgs, items []pendingDelivery) error {
	conn, schema, err := r.destination(ctx, args.RevisionID)
	if err != nil {
		return err
	}
	defer closeTarget(conn)
	tx, err := conn.Begin(ctx)
	if err != nil {
		return err
	}
	defer rollback(tx)
	if err := receiptTable(ctx, tx, schema); err != nil {
		return err
	}
	nodes := []synchronization.Node{}
	roots := []synchronization.Node{}
	deletes := map[string]string{}
	for _, item := range items {
		inserted, err := tx.Exec(ctx, `INSERT INTO `+pgx.Identifier{schema, "log_service_applied_logs"}.Sanitize()+`(source_id,log_id)VALUES($1,$2) ON CONFLICT DO NOTHING`, r.sourceID, item.LogID)
		if err != nil {
			return err
		}
		if inserted.RowsAffected() == 0 {
			continue
		}
		if item.Operation == "delete" {
			deletes[item.Table+"/"+item.Key] = item.Table
			continue
		}
		nodes = append(nodes, item.Dependencies...)
		roots = append(roots, synchronization.Node{Table: item.Table, Row: item.Row})
		delete(deletes, item.Table+"/"+item.Key)
	}
	// A later deletion in the same transaction overrides an earlier upsert of the same row.
	finalRoots := roots[:0]
	for _, root := range roots {
		var row map[string]json.RawMessage
		_ = json.Unmarshal(root.Row, &row)
		var id string
		_ = json.Unmarshal(row["id"], &id)
		if _, deleted := deletes[root.Table+"/"+id]; !deleted {
			finalRoots = append(finalRoots, root)
		}
	}
	if err := r.applyGraph(ctx, tx, schema, nodes, finalRoots); err != nil {
		return err
	}
	if err := deleteRows(ctx, tx, schema, deletes); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// finishDelivery fences the result by attempt identity and completes receipts only after every target succeeded.
func (r *Runtime) finishDelivery(ctx context.Context, items []pendingDelivery, failure *synchronization.Failure) error {
	tx, err := r.store.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer rollback(tx)
	for _, item := range items {
		outcome, status := "succeeded", "succeeded"
		var code, message *string
		var next *time.Time
		if failure != nil {
			code = &failure.Code
			message = &failure.Message
			outcome = "transient_error"
			status = "retry_waiting"
			if failure.Permanent || item.Attempts >= item.Maximum {
				outcome = "permanent_error"
				status = "needs_attention"
			} else {
				at := time.Now().Add(synchronization.RetryDelay(item.Attempts, item.Initial, item.Cap))
				next = &at
			}
		}
		claimed, err := tx.Exec(ctx, `UPDATE log_service_delivery_attempts SET outcome=$2,finished_at=now(),error_code=$3,error_message=$4 WHERE id=$1 AND outcome='running' AND lease_expires_at>now()`, item.AttemptID, outcome, code, message)
		if err != nil {
			return err
		}
		if claimed.RowsAffected() != 1 {
			return errors.New("delivery attempt lease expired before acknowledgment")
		}
		if _, err := tx.Exec(ctx, `UPDATE log_service_deliveries SET status=$2,next_attempt_at=$3,last_error_code=$4,last_error_message=$5,updated_at=now(),completed_at=CASE WHEN $2='succeeded' THEN now() ELSE NULL END WHERE id=$1`, item.ID, status, next, code, message); err != nil {
			return err
		}
	}
	if _, err := tx.Exec(ctx, `UPDATE log_service_log_receipts l SET status='completed',completed_at=now() WHERE l.source_id=$1 AND l.status='pending' AND NOT EXISTS(SELECT 1 FROM log_service_deliveries d WHERE d.receipt_id=l.id AND d.status<>'succeeded')`, r.sourceID); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// classifyDelivery separates transient availability/conflict failures from permanent schema or permission issues.
func classifyDelivery(err error) synchronization.Failure {
	var safe *synchronization.Failure
	if errors.As(err, &safe) {
		return *safe
	}
	var pg *pgconn.PgError
	if errors.As(err, &pg) {
		temporary := pg.Code == "40P01" || pg.Code == "40001" || pg.Code == "55P03" || pg.Code == "53300" || pg.Code == "57P03" || pg.Code == "57P01" || pg.Code == "57P02" || pg.Code == "57014" || (len(pg.Code) >= 2 && pg.Code[:2] == "08")
		return synchronization.Failure{Code: "POSTGRES_" + pg.Code, Message: "Destination rejected the operation; inspect schema, constraints and permissions", Permanent: !temporary}
	}
	return synchronization.Failure{Code: "DESTINATION_UNAVAILABLE", Message: "Destination is unavailable or timed out; verify connection settings", Permanent: false}
}

// Retry restarts the whole failed source transaction as one new attempt cycle.
func (r *Runtime) Retry(ctx context.Context, id string) error {
	tx, err := r.store.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer rollback(tx)
	var args DeliveryArgs
	var status string
	err = tx.QueryRow(ctx, `SELECT d.database_id,d.revision_id,l.source_transaction,d.status FROM log_service_deliveries d JOIN log_service_log_receipts l ON l.id=d.receipt_id WHERE d.id=$1 AND l.source_id=$2 FOR UPDATE OF d`, id, r.sourceID).Scan(&args.DatabaseID, &args.RevisionID, &args.Transaction, &status)
	if err != nil {
		return err
	}
	if status != "needs_attention" {
		return &integrations.Error{Status: 409, Code: "RETRY_NOT_REQUIRED", Message: "Only attention-required deliveries can start a new retry cycle"}
	}
	if _, err := tx.Exec(ctx, `UPDATE log_service_deliveries d SET retry_cycle=retry_cycle+1,attempt_count=0,status='queued',next_attempt_at=NULL,last_error_code=NULL,last_error_message=NULL,updated_at=now() FROM log_service_log_receipts l WHERE l.id=d.receipt_id AND d.database_id=$1 AND d.revision_id=$2 AND l.source_transaction=$3 AND d.status<>'succeeded'`, args.DatabaseID, args.RevisionID, args.Transaction); err != nil {
		return err
	}
	if err := r.enqueue(ctx, tx, args); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// Deliveries returns bounded operational rows with failures first and no captured business payloads.
func (r *Runtime) Deliveries(ctx context.Context) ([]synchronization.DeliveryView, error) {
	rows, err := r.store.pool.Query(ctx, `SELECT d.id,e.name,l.reference_table,d.status,d.attempt_count,v.max_attempts,d.retry_cycle,d.last_error_code,d.last_error_message,d.next_attempt_at FROM log_service_deliveries d JOIN log_service_external_databases e ON e.id=d.database_id JOIN log_service_database_revisions v ON v.id=d.revision_id JOIN log_service_log_receipts l ON l.id=d.receipt_id WHERE l.source_id=$1 ORDER BY CASE WHEN d.status='needs_attention' THEN 0 WHEN d.status='succeeded' THEN 2 ELSE 1 END,d.created_at DESC,d.id LIMIT 100`, r.sourceID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := []synchronization.DeliveryView{}
	for rows.Next() {
		var view synchronization.DeliveryView
		if err := rows.Scan(&view.ID, &view.DatabaseName, &view.Table, &view.Status, &view.Attempts, &view.Maximum, &view.Cycle, &view.ErrorCode, &view.ErrorMessage, &view.NextAttemptAt); err != nil {
			return nil, err
		}
		result = append(result, view)
	}
	return result, rows.Err()
}

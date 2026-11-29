package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jawimanagement/log-services/internal/application/integrations"
	"github.com/jawimanagement/log-services/internal/application/synchronization"
)

// ScheduleBootstrap freezes the confirmed revision and refuses to overwrite unresolved delivery work.
func (r *Runtime) ScheduleBootstrap(ctx context.Context, id, revision string) error {
	ready, _ := r.Health()
	if !ready {
		return &integrations.Error{Status: 503, Code: "DELIVERY_UNAVAILABLE", Message: "Delivery runtime is not ready; verify scoring migrations and service configuration"}
	}
	if !r.operations.TryLock() {
		return &integrations.Error{Status: 409, Code: "SYNCHRONIZATION_BUSY", Message: "Synchronization is busy. Wait for the current operation and try again"}
	}
	defer r.operations.Unlock()
	tx, err := r.store.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer rollback(tx)
	var current, status string
	err = tx.QueryRow(ctx, `SELECT d.current_revision_id,b.status FROM log_service_external_databases d JOIN log_service_database_bootstraps b ON b.database_id=d.id WHERE d.id=$1 AND d.source_id=$2 FOR UPDATE OF d`, id, r.sourceID).Scan(&current, &status)
	if err != nil {
		return err
	}
	if current != revision {
		return &integrations.Error{Status: 409, Code: "REVISION_CHANGED", Message: "Reload this integration before initializing it"}
	}
	if status == "copying" || status == "catching_up" {
		return nil
	}
	var pending bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM log_service_deliveries WHERE database_id=$1 AND status<>'succeeded')`, id).Scan(&pending); err != nil {
		return err
	}
	if pending {
		return &integrations.Error{Status: 409, Code: "DELIVERIES_PENDING", Message: "Complete or repair outstanding deliveries before initializing a new baseline"}
	}
	if _, err := tx.Exec(ctx, `UPDATE log_service_external_databases SET enabled=false,updated_at=now() WHERE id=$1`, id); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `UPDATE log_service_database_bootstraps SET status='copying',started_at=now(),completed_at=NULL,last_error_code=NULL,last_error_message=NULL WHERE database_id=$1`, id); err != nil {
		return err
	}
	if err := r.enqueue(ctx, tx, BootstrapArgs{DatabaseID: id, RevisionID: revision}); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// Disable stops new routing; already captured obligations keep their original connection and finish normally.
func (r *Runtime) Disable(ctx context.Context, id string) error {
	result, err := r.store.pool.Exec(ctx, `UPDATE log_service_external_databases d SET enabled=false,updated_at=now() FROM log_service_database_bootstraps b WHERE d.id=$1 AND d.source_id=$2 AND b.database_id=d.id AND b.status NOT IN ('copying','catching_up')`, id, r.sourceID)
	if err != nil {
		return err
	}
	if result.RowsAffected() == 0 {
		return &integrations.Error{Status: 409, Code: "BOOTSTRAP_BUSY", Message: "Integration is missing or initialization is still running"}
	}
	return nil
}

// bootstrap establishes a consistent copy and capture handoff while source writes are held briefly.
func (r *Runtime) bootstrap(ctx context.Context, args BootstrapArgs) error {
	r.operations.Lock()
	defer r.operations.Unlock()
	stored, err := r.store.LoadIntegration(ctx, r.sourceID, args.DatabaseID)
	if err != nil {
		return err
	}
	if stored.RevisionID != args.RevisionID {
		return errors.New("bootstrap revision changed")
	}
	sourceConn, err := pgx.ConnectConfig(ctx, r.source.pool.Config().ConnConfig.Copy())
	if err != nil {
		return err
	}
	defer closeTarget(sourceConn)
	if _, err := sourceConn.Exec(ctx, `SELECT pg_advisory_lock($1)`, sourceWriteLock); err != nil {
		return err
	}
	// All preceding source transactions are committed; route their obligations before adding this target.
	for {
		group, err := r.source.Next(ctx)
		if err != nil {
			return err
		}
		if len(group.Changes) == 0 {
			break
		}
		if err := r.Capture(ctx, group); err != nil {
			return err
		}
		if err := r.source.MarkCaptured(ctx, group); err != nil {
			return err
		}
	}
	if err := r.historical(ctx); err != nil {
		return err
	}
	sourceTx, err := sourceConn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return err
	}
	defer rollback(sourceTx)
	tables, all, roots, err := r.snapshotRows(ctx, sourceTx, stored.Tables)
	if err != nil {
		return err
	}
	_ = tables
	conn, schema, err := r.destination(ctx, args.RevisionID)
	if err != nil {
		return err
	}
	defer closeTarget(conn)
	// Recheck the destination identity before any replacement, including after a changed DNS resolution.
	var sourceName, targetName string
	var sourceIdentity, targetIdentity time.Time
	if err := sourceTx.QueryRow(ctx, `SELECT current_database(),pg_postmaster_start_time()`).Scan(&sourceName, &sourceIdentity); err != nil {
		return err
	}
	if err := conn.QueryRow(ctx, `SELECT current_database(),pg_postmaster_start_time()`).Scan(&targetName, &targetIdentity); err != nil {
		return err
	}

	if sourceName == targetName && sourceIdentity.Equal(targetIdentity) {
		return errors.New("source cannot be its own destination")
	}
	var serviceName string
	var serviceIdentity time.Time
	if err := r.store.pool.QueryRow(ctx, `SELECT current_database(),pg_postmaster_start_time()`).Scan(&serviceName, &serviceIdentity); err != nil {
		return err
	}
	if targetName == serviceName && targetIdentity.Equal(serviceIdentity) {
		return errors.New("service database cannot be a destination")
	}
	target, err := conn.Begin(ctx)
	if err != nil {
		return err
	}
	defer rollback(target)
	if err := receiptTable(ctx, target, schema); err != nil {
		return err
	}
	for _, name := range stored.Tables {
		if name == "match_schedule" {
			if _, err := target.Exec(ctx, `WITH numbered AS(SELECT id,-row_number()OVER(ORDER BY id)::int n FROM `+pgx.Identifier{schema, name}.Sanitize()+`) UPDATE `+pgx.Identifier{schema, name}.Sanitize()+` m SET bracket_number=n.n,schedule_number=NULL FROM numbered n WHERE n.id=m.id`); err != nil {
				return err
			}
		}
	}
	if err := r.applyGraph(ctx, target, schema, all, roots); err != nil {
		return err
	}
	// Only selected tables are authoritative mirrors; prerequisites are inserted only when missing.
	sourceIDs := map[string][]string{}
	for _, name := range stored.Tables {
		sourceIDs[name] = []string{}
	}
	for _, root := range roots {
		var row struct {
			ID string `json:"id"`
		}
		_ = json.Unmarshal(root.Row, &row)
		sourceIDs[root.Table] = append(sourceIDs[root.Table], row.ID)
	}
	deletes := map[string]string{}
	for name, ids := range sourceIDs {
		rows, err := target.Query(ctx, `SELECT id::text FROM `+pgx.Identifier{schema, name}.Sanitize()+` WHERE NOT(id::text=ANY($1))`, ids)
		if err != nil {
			return err
		}
		for rows.Next() {
			var id string
			if err := rows.Scan(&id); err != nil {
				rows.Close()
				return err
			}
			deletes[name+"/"+id] = name
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return err
		}
	}
	if err := deleteRows(ctx, target, schema, deletes); err != nil {
		return err
	}
	if err := target.Commit(ctx); err != nil {
		return err
	}
	completion, err := r.store.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer rollback(completion)
	if _, err := completion.Exec(ctx, `UPDATE log_service_database_bootstraps SET status='ready',completed_at=now(),last_error_code=NULL,last_error_message=NULL WHERE database_id=$1 AND revision_id=$2`, args.DatabaseID, args.RevisionID); err != nil {
		return err
	}
	if _, err := completion.Exec(ctx, `UPDATE log_service_external_databases SET enabled=true,updated_at=now() WHERE id=$1 AND current_revision_id=$2`, args.DatabaseID, args.RevisionID); err != nil {
		return err
	}
	_, err = completion.Exec(ctx, `UPDATE log_service_sources SET initialized_at=coalesce(initialized_at,now()) WHERE id=$1`, r.sourceID)
	if err != nil {
		return err
	}
	return completion.Commit(ctx)
}

// snapshotRows reads a bounded source snapshot and expands only prerequisites reachable from selected rows.
func (r *Runtime) snapshotRows(ctx context.Context, tx pgx.Tx, selected []string) (map[string]targetTable, []synchronization.Node, []synchronization.Node, error) {
	tables := map[string]targetTable{}
	queue := append([]string(nil), selected...)
	for len(queue) > 0 {
		name := queue[0]
		queue = queue[1:]
		if _, ok := tables[name]; ok {
			continue
		}
		if !r.allowed(name) && name != "users" && name != "roles" {
			return nil, nil, nil, errors.New("unsupported bootstrap prerequisite")
		}
		info, err := tableMetadata(ctx, tx, r.source.schema, name)
		if err != nil {
			return nil, nil, nil, err
		}
		tables[name] = info
		for _, column := range info.Columns {
			if column.Parent != "" {
				queue = append(queue, column.Parent)
			}
		}
	}
	nodes := map[string]synchronization.Node{}
	rowsByKey := map[string]map[string]json.RawMessage{}
	total := 0
	for name := range tables {
		rows, err := tx.Query(ctx, `SELECT to_jsonb(t) FROM `+pgx.Identifier{r.source.schema, name}.Sanitize()+` t`)
		if err != nil {
			return nil, nil, nil, err
		}
		for rows.Next() {
			var data []byte
			if err := rows.Scan(&data); err != nil {
				rows.Close()
				return nil, nil, nil, err
			}
			total += len(data)
			if total > 64*1024*1024 {
				rows.Close()
				return nil, nil, nil, errors.New("bootstrap snapshot exceeds the 64 MiB in-memory limit")
			}
			var row map[string]json.RawMessage
			if err := json.Unmarshal(data, &row); err != nil {
				rows.Close()
				return nil, nil, nil, err
			}
			var id string
			_ = json.Unmarshal(row["id"], &id)
			key := name + "/" + id
			nodes[key] = synchronization.Node{Table: name, Row: data}
			rowsByKey[key] = row
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return nil, nil, nil, err
		}
	}
	seen := map[string]bool{}
	keys := []string{}
	roots := []synchronization.Node{}
	for key, node := range nodes {
		for _, name := range selected {
			if name == node.Table {
				keys = append(keys, key)
				roots = append(roots, node)
				break
			}
		}
	}
	all := []synchronization.Node{}
	for len(keys) > 0 {
		key := keys[0]
		keys = keys[1:]
		if seen[key] {
			continue
		}
		seen[key] = true
		node, ok := nodes[key]
		if !ok {
			return nil, nil, nil, errors.New("source prerequisite is missing")
		}
		all = append(all, node)
		for _, column := range tables[node.Table].Columns {
			if column.Parent == "" {
				continue
			}
			var id string
			_ = json.Unmarshal(rowsByKey[key][column.Name], &id)
			if id != "" {
				keys = append(keys, column.Parent+"/"+id)
			}
		}
	}
	return tables, all, roots, nil
}

// historical classifies pre-outbox successful audits explicitly; failed audits remain untouched.
func (r *Runtime) historical(ctx context.Context) error {
	for {
		rows, err := r.source.pool.Query(ctx, `SELECT to_jsonb(l) FROM logs l WHERE status='success' AND NOT processed AND NOT EXISTS(SELECT 1 FROM log_service_source_changes c WHERE c.log_id=l.id) ORDER BY created_at,id LIMIT 200`)
		if err != nil {
			return err
		}
		data := [][]byte{}
		for rows.Next() {
			var raw []byte
			if err := rows.Scan(&raw); err != nil {
				rows.Close()
				return err
			}
			data = append(data, raw)
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return err
		}
		if len(data) == 0 {
			return nil
		}
		ids := []string{}
		tx, err := r.store.pool.Begin(ctx)
		if err != nil {
			return err
		}
		for _, raw := range data {
			var log struct {
				ID, ReferenceTable, ReferenceColumn, ReferenceValue string
				CreatedAt                                           float64
			}
			var row map[string]json.RawMessage
			_ = json.Unmarshal(raw, &row)
			_ = json.Unmarshal(row["id"], &log.ID)
			_ = json.Unmarshal(row["reference_table"], &log.ReferenceTable)
			_ = json.Unmarshal(row["reference_column"], &log.ReferenceColumn)
			_ = json.Unmarshal(row["reference_value"], &log.ReferenceValue)
			_ = json.Unmarshal(row["created_at"], &log.CreatedAt)
			_, err = tx.Exec(ctx, `INSERT INTO log_service_log_receipts(id,source_id,log_id,source_created_at,reference_table,reference_column,reference_value,audit_snapshot,status,ignore_reason,completed_at)VALUES($1,$2,$3,$4,$5,$6,$7,$8,'ignored','historical_baseline',now()) ON CONFLICT(source_id,log_id) DO NOTHING`, integrations.NewID(), r.sourceID, log.ID, log.CreatedAt, log.ReferenceTable, log.ReferenceColumn, log.ReferenceValue, string(raw))
			if err != nil {
				rollback(tx)
				return err
			}
			ids = append(ids, log.ID)
		}
		if err := tx.Commit(ctx); err != nil {
			return err
		}
		if err := r.source.Acknowledge(ctx, ids); err != nil {
			return err
		}
		if err := r.MarkAcknowledged(ctx, ids); err != nil {
			return err
		}
	}
}

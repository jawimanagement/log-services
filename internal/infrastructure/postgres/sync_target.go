package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"sort"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jawimanagement/log-services/internal/application/synchronization"
	"github.com/jawimanagement/log-services/internal/infrastructure/config"
)

type targetColumn struct {
	Name                 string
	Nullable             bool
	Parent, ParentColumn string
	Generated            bool
}
type targetTable struct {
	Name    string
	Columns []targetColumn
}

// destination opens exactly the immutable connection selected when an obligation was captured.
func (r *Runtime) destination(ctx context.Context, revision string) (*pgx.Conn, string, error) {
	var settings config.Database
	var port int
	var timeout int
	var ciphertext []byte
	var schema string
	err := r.store.pool.QueryRow(ctx, `SELECT v.host,v.port,v.database_name,v.username,v.password_ciphertext,v.tls_mode,v.connect_timeout_secs,(SELECT min(schema_name) FROM log_service_database_tables WHERE revision_id=v.id) FROM log_service_database_revisions v JOIN log_service_external_databases d ON d.id=v.database_id WHERE v.id=$1 AND d.source_id=$2`, revision, r.sourceID).Scan(&settings.Host, &port, &settings.Name, &settings.User, &ciphertext, &settings.SSLMode, &timeout, &schema)
	if err != nil {
		return nil, "", err
	}
	settings.Password, err = r.vault.Decrypt(ciphertext, revision)
	if err != nil {
		return nil, "", &synchronization.Failure{Code: "CREDENTIAL_UNAVAILABLE", Message: "Cannot decrypt the retained database credential", Permanent: true}
	}
	settings.Port = uint16(port)
	settings.Schema = schema
	settings.MaxConnections = 1
	settings.ConnectTimeout = time.Duration(timeout) * time.Second
	cfg, err := connectionConfig(settings)
	if err != nil {
		return nil, "", err
	}
	conn, err := pgx.ConnectConfig(ctx, cfg.ConnConfig)
	return conn, schema, err
}

// closeTarget bounds disconnect cleanup even when the destination becomes unreachable.
func closeTarget(conn *pgx.Conn) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_ = conn.Close(ctx)
}

// tableMetadata reads trusted target columns and single-column foreign keys for dependency ordering.
func tableMetadata(ctx context.Context, tx pgx.Tx, schema, name string) (targetTable, error) {
	result := targetTable{Name: name}
	rows, err := tx.Query(ctx, `SELECT a.attname,NOT a.attnotnull,a.attgenerated<>'',coalesce(p.relname,''),coalesce(b.attname,'')
 FROM pg_class t JOIN pg_namespace n ON n.oid=t.relnamespace JOIN pg_attribute a ON a.attrelid=t.oid
 LEFT JOIN pg_constraint c ON c.conrelid=t.oid AND c.contype='f' AND cardinality(c.conkey)=1 AND c.conkey[1]=a.attnum
 LEFT JOIN pg_class p ON p.oid=c.confrelid LEFT JOIN pg_attribute b ON b.attrelid=p.oid AND b.attnum=c.confkey[1]
 WHERE n.nspname=$1 AND t.relname=$2 AND t.relkind='r' AND a.attnum>0 AND NOT a.attisdropped ORDER BY a.attnum`, schema, name)
	if err != nil {
		return result, err
	}
	defer rows.Close()
	for rows.Next() {
		var column targetColumn
		if err := rows.Scan(&column.Name, &column.Nullable, &column.Generated, &column.Parent, &column.ParentColumn); err != nil {
			return result, err
		}
		if column.ParentColumn != "" && column.ParentColumn != "id" {
			return result, errors.New("unsupported destination foreign key")
		}
		result.Columns = append(result.Columns, column)
	}
	if len(result.Columns) == 0 {
		return result, &synchronization.Failure{Code: "TABLE_MISSING", Message: "A destination table is missing", Permanent: true}
	}
	return result, rows.Err()
}

type targetNode struct {
	Table    string
	ID       string
	Row      map[string]json.RawMessage
	Root     bool
	Inserted bool
}

// applyGraph inserts missing prerequisites, breaks nullable cycles, then restores complete root records.
func (r *Runtime) applyGraph(ctx context.Context, tx pgx.Tx, schema string, nodes []synchronization.Node, roots []synchronization.Node) error {
	byKey := map[string]*targetNode{}
	metadata := map[string]targetTable{}
	add := func(node synchronization.Node, root bool) error {
		if !r.allowed(node.Table) && node.Table != "users" && node.Table != "roles" {
			return errors.New("unsupported prerequisite table")
		}
		var row map[string]json.RawMessage
		if err := json.Unmarshal(node.Row, &row); err != nil {
			return err
		}
		var id string
		if err := json.Unmarshal(row["id"], &id); err != nil {
			return err
		}
		if node.Table == "users" {
			row["password"] = json.RawMessage(`""`)
		}
		key := node.Table + "/" + id
		if existing := byKey[key]; existing != nil && !root {
			return nil
		}
		byKey[key] = &targetNode{Table: node.Table, ID: id, Row: row, Root: root}
		return nil
	}
	for _, node := range nodes {
		if err := add(node, false); err != nil {
			return err
		}
	}
	for _, node := range roots {
		if err := add(node, true); err != nil {
			return err
		}
	}
	for _, node := range byKey {
		if _, ok := metadata[node.Table]; !ok {
			info, err := tableMetadata(ctx, tx, schema, node.Table)
			if err != nil {
				return err
			}
			metadata[node.Table] = info
		}
	}
	// Free unique schedule/bracket numbers before inserting or updating this transaction's roots.
	index := 0
	var smallest int
	if _, ok := metadata["match_schedule"]; ok {
		if err := tx.QueryRow(ctx, `SELECT coalesce(least(min(bracket_number),0),0) FROM `+pgx.Identifier{schema, "match_schedule"}.Sanitize()).Scan(&smallest); err != nil {
			return err
		}
	}
	for _, key := range sortedNodeKeys(byKey) {
		node := byKey[key]
		if node.Root && node.Table == "match_schedule" {
			index++
			if _, err := tx.Exec(ctx, `UPDATE `+pgx.Identifier{schema, node.Table}.Sanitize()+` SET schedule_number=NULL,bracket_number=$2 WHERE id=$1`, node.ID, smallest-index); err != nil {
				return err
			}
		}
	}
	pending := map[string]*targetNode{}
	for key, node := range byKey {
		pending[key] = node
	}
	for len(pending) > 0 {
		progress := false
		keys := make([]string, 0, len(pending))
		for key := range pending {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		for _, key := range keys {
			node := pending[key]
			ready := true
			for _, column := range metadata[node.Table].Columns {
				if column.Parent == "" || column.Nullable {
					continue
				}
				var id string
				_ = json.Unmarshal(node.Row[column.Name], &id)
				if _, waiting := pending[column.Parent+"/"+id]; waiting {
					ready = false
					break
				}
			}
			if !ready {
				continue
			}
			row := map[string]json.RawMessage{}
			for key, value := range node.Row {
				row[key] = value
			}
			for _, column := range metadata[node.Table].Columns {
				if column.Parent != "" && column.Nullable {
					row[column.Name] = json.RawMessage(`null`)
				}
			}
			inserted, err := writeRow(ctx, tx, schema, metadata[node.Table], row, false)
			if err != nil {
				return err
			}
			node.Inserted = inserted
			delete(pending, key)
			progress = true
		}
		if !progress {
			return &synchronization.Failure{Code: "FOREIGN_KEY_CYCLE", Message: "Mandatory cyclic references require an explicit delivery handler", Permanent: true}
		}
	}
	for _, key := range sortedNodeKeys(byKey) {
		node := byKey[key]
		if node.Root || node.Inserted {
			if _, err := writeRow(ctx, tx, schema, metadata[node.Table], node.Row, true); err != nil {
				return err
			}
		}
	}
	return nil
}

// sortedNodeKeys makes target writes deterministic across retries.
func sortedNodeKeys(nodes map[string]*targetNode) []string {
	keys := make([]string, 0, len(nodes))
	for key := range nodes {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

// writeRow binds JSON values through PostgreSQL's typed record conversion; SQL identifiers come from catalogs.
func writeRow(ctx context.Context, tx pgx.Tx, schema string, table targetTable, row map[string]json.RawMessage, update bool) (bool, error) {
	columns := []string{}
	selected := []string{}
	assignments := []string{}
	for _, column := range table.Columns {
		if column.Generated {
			continue
		}
		if _, ok := row[column.Name]; !ok {
			return false, &synchronization.Failure{Code: "SCHEMA_INCOMPATIBLE", Message: "Captured row and destination columns are incompatible", Permanent: true}
		}
		name := pgx.Identifier{column.Name}.Sanitize()
		columns = append(columns, name)
		selected = append(selected, "v."+name)
		if column.Name != "id" {
			assignments = append(assignments, name+"=excluded."+name)
		}
	}
	data, err := json.Marshal(row)
	if err != nil {
		return false, err
	}
	relation := pgx.Identifier{schema, table.Name}.Sanitize()
	conflict := "DO NOTHING"
	if update {
		conflict = "DO UPDATE SET " + join(assignments)
	}
	query := `INSERT INTO ` + relation + ` (` + join(columns) + `) SELECT ` + join(selected) + ` FROM jsonb_populate_record(NULL::` + relation + `,$1::jsonb) v ON CONFLICT(id) ` + conflict
	tag, err := tx.Exec(ctx, query, string(data))
	return tag.RowsAffected() > 0, err
}

// join joins trusted SQL fragments without accepting user-controlled identifier text.
func join(parts []string) string {
	result := ""
	for i, part := range parts {
		if i > 0 {
			result += ","
		}
		result += part
	}
	return result
}

// receiptTable installs the destination's atomic idempotency ledger in its selected schema.
func receiptTable(ctx context.Context, tx pgx.Tx, schema string) error {
	_, err := tx.Exec(ctx, `CREATE TABLE IF NOT EXISTS `+pgx.Identifier{schema, "log_service_applied_logs"}.Sanitize()+` (source_id char(26) NOT NULL,log_id char(26) NOT NULL,applied_at timestamptz NOT NULL DEFAULT now(),PRIMARY KEY(source_id,log_id))`)
	return err
}

// deleteRows clears nullable cycles and deletes children before mandatory parents within one transaction.
func deleteRows(ctx context.Context, tx pgx.Tx, schema string, deletes map[string]string) error {
	type candidate struct {
		table targetTable
		row   map[string]json.RawMessage
		id    string
	}
	pending := map[string]candidate{}
	for key, name := range deletes {
		info, err := tableMetadata(ctx, tx, schema, name)
		if err != nil {
			return err
		}
		var id string
		for i := len(name) + 1; i < len(key); i++ {
			id += string(key[i])
		}
		nullable := []string{}
		for _, column := range info.Columns {
			if column.Parent != "" && column.Nullable {
				nullable = append(nullable, pgx.Identifier{column.Name}.Sanitize()+"=NULL")
			}
		}
		if len(nullable) > 0 {
			if _, err := tx.Exec(ctx, `UPDATE `+pgx.Identifier{schema, name}.Sanitize()+` SET `+join(nullable)+` WHERE id=$1`, id); err != nil {
				return err
			}
		}
		var data []byte
		err = tx.QueryRow(ctx, `SELECT to_jsonb(t) FROM `+pgx.Identifier{schema, name}.Sanitize()+` t WHERE id=$1`, id).Scan(&data)
		if errors.Is(err, pgx.ErrNoRows) {
			continue
		}
		if err != nil {
			return err
		}
		var row map[string]json.RawMessage
		_ = json.Unmarshal(data, &row)
		pending[key] = candidate{info, row, id}
	}
	for len(pending) > 0 {
		progress := false
		for key, node := range pending {
			blocked := false
			for childKey, child := range pending {
				if childKey == key {
					continue
				}
				for _, column := range child.table.Columns {
					if column.Parent != node.table.Name || column.Nullable {
						continue
					}
					var parent string
					_ = json.Unmarshal(child.row[column.Name], &parent)
					if parent == node.id {
						blocked = true
					}
				}
			}
			if blocked {
				continue
			}
			if _, err := tx.Exec(ctx, `DELETE FROM `+pgx.Identifier{schema, node.table.Name}.Sanitize()+` WHERE id=$1`, node.id); err != nil {
				return err
			}
			delete(pending, key)
			progress = true
		}
		if !progress {
			return &synchronization.Failure{Code: "FOREIGN_KEY_CYCLE", Message: "Mandatory cyclic deletions require an explicit handler", Permanent: true}
		}
	}
	return nil
}

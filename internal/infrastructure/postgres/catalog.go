package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jawimanagement/log-services/internal/application/integrations"
	"github.com/jawimanagement/log-services/internal/infrastructure/config"
)

// Catalog owns a small lazy source pool; it never migrates or writes to scoring tables.
type Catalog struct {
	pool   *pgxpool.Pool
	schema string
}

// OpenCatalog creates a lazy one-connection source pool independently from management readiness.
func OpenCatalog(ctx context.Context, settings config.Database) (*Catalog, error) {
	cfg, err := connectionConfig(settings)
	if err != nil {
		return nil, err
	}
	cfg.MaxConns = 1
	cfg.ConnConfig.RuntimeParams["default_transaction_read_only"] = "on"
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, errors.New("invalid source database settings")
	}
	return &Catalog{pool: pool, schema: settings.Schema}, nil
}

// Close releases the source catalog's connections during shutdown.
func (c *Catalog) Close() { c.pool.Close() }

// Tables discovers allowlisted business tables and their required column and primary-key contracts.
func (c *Catalog) Tables(ctx context.Context) ([]integrations.Table, error) {
	const allowed = `athletes category age_group weight_class weight events contingent participant participant_team draw match_schedule match_schedule_calls weight_verification weight_verification_calls scores final_score winner`
	rows, err := c.pool.Query(ctx, `SELECT c.relname,a.attname,format_type(a.atttypid,a.atttypmod),a.attnotnull,
 EXISTS(SELECT 1 FROM pg_index i WHERE i.indrelid=c.oid AND i.indisprimary AND a.attnum=ANY(i.indkey))
 FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace JOIN pg_attribute a ON a.attrelid=c.oid
 WHERE n.nspname=$1 AND c.relkind='r' AND a.attnum>0 AND NOT a.attisdropped AND has_table_privilege(c.oid,'SELECT')
 AND c.relname=ANY(string_to_array($2,' ')) ORDER BY c.relname,a.attnum`, c.schema, allowed)
	if err != nil {
		return nil, &integrations.Error{Status: 503, Code: "SOURCE_UNAVAILABLE", Message: "Cannot read the scoring source table catalog"}
	}
	defer rows.Close()
	result := []integrations.Table{}
	for rows.Next() {
		var name string
		var column integrations.Column
		if err := rows.Scan(&name, &column.Name, &column.Type, &column.NotNull, &column.Primary); err != nil {
			return nil, databaseError("read source table", err)
		}
		if len(result) == 0 || result[len(result)-1].Name != name {
			result = append(result, integrations.Table{Name: name, Schema: c.schema, Columns: []integrations.Column{}})
		}
		last := &result[len(result)-1]
		last.Columns = append(last.Columns, column)
		last.ColumnCount++
	}
	if err := rows.Err(); err != nil {
		return nil, databaseError("read source tables", err)
	}
	return result, nil
}

// Probe checks PostgreSQL destinations with bounded connections and no row writes.
type Probe struct {
	Source  *Catalog
	Service *Store
}

// Check compares selected tables and rejects the scoring or service database as a destination.
func (p *Probe) Check(ctx context.Context, input integrations.Settings, tables []integrations.Table) error {
	cfg, err := connectionConfig(config.Database{Host: input.Host, Port: uint16(input.Port), Name: input.DatabaseName, User: input.Username, Password: input.Password, Schema: tables[0].Schema, SSLMode: input.TLSMode, MaxConnections: 1, ConnectTimeout: time.Duration(input.ConnectTimeoutSecs) * time.Second})
	if err != nil {
		return err
	}
	conn, err := pgx.ConnectConfig(ctx, cfg.ConnConfig)
	if err != nil {
		return err
	}
	defer func() {
		closing, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = conn.Close(closing)
	}()
	// Postmaster start time plus database name identifies the same local instance across host aliases.
	var targetName string
	var targetStart time.Time
	var writableSession bool
	if err := conn.QueryRow(ctx, `SELECT current_database(),pg_postmaster_start_time(),NOT pg_is_in_recovery() AND current_setting('transaction_read_only')='off'`).Scan(&targetName, &targetStart, &writableSession); err != nil {
		return err
	}
	if !writableSession {
		return &integrations.Error{Status: 400, Code: "READ_ONLY_DESTINATION", Message: "The destination connection must support writes"}
	}
	for _, pool := range []*pgxpool.Pool{p.Source.pool, p.Service.pool} {
		var name string
		var start time.Time
		if err := pool.QueryRow(ctx, `SELECT current_database(),pg_postmaster_start_time()`).Scan(&name, &start); err != nil {
			return err
		}
		if name == targetName && start.Equal(targetStart) {
			return &integrations.Error{Status: 400, Code: "UNSAFE_DESTINATION", Message: "Choose a destination different from the scoring source and service databases"}
		}
	}
	for _, table := range tables {
		rows, err := conn.Query(ctx, `SELECT a.attname,format_type(a.atttypid,a.atttypmod),a.attnotnull,
 EXISTS(SELECT 1 FROM pg_index i WHERE i.indrelid=c.oid AND i.indisprimary AND a.attnum=ANY(i.indkey)),
 has_schema_privilege(n.oid,'USAGE') AND NOT c.relrowsecurity AND has_table_privilege(c.oid,'SELECT') AND has_table_privilege(c.oid,'INSERT') AND has_table_privilege(c.oid,'UPDATE') AND has_table_privilege(c.oid,'DELETE')
 FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace JOIN pg_attribute a ON a.attrelid=c.oid
 WHERE n.nspname=$1 AND c.relname=$2 AND c.relkind='r' AND a.attnum>0 AND NOT a.attisdropped ORDER BY a.attnum`, table.Schema, table.Name)
		if err != nil {
			return err
		}
		actual := map[string]integrations.Column{}
		writable := true
		for rows.Next() {
			var column integrations.Column
			var grants bool
			if err := rows.Scan(&column.Name, &column.Type, &column.NotNull, &column.Primary, &grants); err != nil {
				rows.Close()
				return err
			}
			actual[column.Name] = column
			writable = writable && grants
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return err
		}
		if !writable || len(actual) != len(table.Columns) {
			return &integrations.Error{Status: 400, Code: "INCOMPATIBLE_TABLE", Message: "Selected tables must exist with matching columns and SELECT/INSERT/UPDATE/DELETE permissions"}
		}
		for _, column := range table.Columns {
			if actual[column.Name] != column {
				return &integrations.Error{Status: 400, Code: "INCOMPATIBLE_TABLE", Message: "Selected table column types, nullability or primary keys do not match the scoring source"}
			}
		}
	}
	return nil
}

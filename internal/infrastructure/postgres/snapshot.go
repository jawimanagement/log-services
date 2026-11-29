package postgres

import (
	"context"
	"encoding/json"
	"reflect"

	"github.com/jackc/pgx/v5"
)

var serviceTables = []string{
	"log_service_sources", "log_service_database_connection_tests",
	"log_service_external_databases", "log_service_database_revisions",
	"log_service_database_tables", "log_service_database_bootstraps",
	"log_service_log_receipts", "log_service_deliveries",
	"log_service_delivery_attempts", "log_service_control", "log_service_worker_heartbeats",
}

var peerTables = []string{
	"log_service_peer_nodes", "log_service_peers", "log_service_peer_credentials",
	"log_service_peer_routes", "log_service_peer_groups", "log_service_peer_applications",
	"log_service_peer_forwarding", "log_service_peer_attempts", "log_service_peer_subscriptions",
	"log_service_peer_feed", "log_service_peer_progress",
}

var peerReceiverTables = []string{"log_service_peer_inbound_credentials", "log_service_peer_inbound_grants"}
var peerApplicationTables = []string{"log_service_peer_application_attempts"}
var peerCloudTables = []string{"log_service_peer_pulls", "log_service_peer_pull_groups", "log_service_peer_pull_attempts"}
var peerSnapshotTables = []string{"log_service_peer_snapshots", "log_service_peer_snapshot_pages", "log_service_peer_snapshot_installs", "log_service_peer_snapshot_downloads", "log_service_peer_retention"}
var peerConfigTables = []string{"log_service_peer_node_config", "log_service_peer_config_revisions", "log_service_peer_config_audit"}

// tablesAtVersion keeps old migration snapshots verifiable after additive schema upgrades.
func tablesAtVersion(version int) []string {
	tables := append([]string{}, serviceTables...)
	if version >= 3 {
		tables = append(tables, peerTables...)
	}
	if version >= 4 {
		tables = append(tables, peerReceiverTables...)
	}
	if version >= 5 {
		tables = append(tables, peerApplicationTables...)
	}
	if version >= 7 {
		tables = append(tables, peerCloudTables...)
	}
	if version >= 8 {
		tables = append(tables, peerSnapshotTables...)
	}
	if version >= 9 {
		tables = append(tables, peerConfigTables...)
	}
	return tables
}

// schemaSnapshot records the schema established by a committed service migration.
type schemaSnapshot struct {
	Routines    map[string]string `json:",omitempty"`
	Triggers    map[string]string `json:",omitempty"`
	Columns     map[string]json.RawMessage
	Constraints map[string]string
	Indexes     map[string]string
}

// snapshot reads managed columns, constraints and indexes from PostgreSQL's catalog.
func snapshot(ctx context.Context, conn *pgx.Conn, schema string) (schemaSnapshot, error) {
	return snapshotTables(ctx, conn, schema, tablesAtVersion(9))
}

// snapshotTables inspects an explicit ownership set without pulling business or River tables into a ledger.
func snapshotTables(ctx context.Context, conn *pgx.Conn, schema string, tables []string) (schemaSnapshot, error) {
	const query = `
 SELECT jsonb_build_object(
  'Columns', coalesce((
   SELECT jsonb_object_agg(t.relname, (
    SELECT jsonb_agg(jsonb_build_object(
     'name',a.attname, 'type',format_type(a.atttypid,a.atttypmod),
     'not_null',a.attnotnull, 'identity',a.attidentity, 'generated',a.attgenerated,
     'default',pg_get_expr(d.adbin,d.adrelid)
    ) ORDER BY a.attnum)
    FROM pg_attribute a LEFT JOIN pg_attrdef d ON d.adrelid=a.attrelid AND d.adnum=a.attnum
    WHERE a.attrelid=t.oid AND a.attnum>0 AND NOT a.attisdropped
   ))
   FROM pg_class t JOIN pg_namespace n ON n.oid=t.relnamespace
   WHERE n.nspname=$1 AND t.relname=ANY($2) AND t.relkind='r'
  ), '{}'::jsonb),
  'Constraints', coalesce((
   SELECT jsonb_object_agg(t.relname || '.' || c.conname, pg_get_constraintdef(c.oid, true))
   FROM pg_constraint c JOIN pg_class t ON t.oid=c.conrelid JOIN pg_namespace n ON n.oid=t.relnamespace
   WHERE n.nspname=$1 AND t.relname=ANY($2)
  ), '{}'::jsonb),
  'Indexes', coalesce((
   SELECT jsonb_object_agg(i.relname, pg_get_indexdef(i.oid))
   FROM pg_index x JOIN pg_class t ON t.oid=x.indrelid JOIN pg_class i ON i.oid=x.indexrelid
    JOIN pg_namespace n ON n.oid=t.relnamespace
   WHERE n.nspname=$1 AND t.relname=ANY($2)
  ), '{}'::jsonb)
 )`
	var data []byte
	if err := conn.QueryRow(ctx, query, schema, tables).Scan(&data); err != nil {
		return schemaSnapshot{}, databaseError("inspect service schema", err)
	}
	var result schemaSnapshot
	if err := json.Unmarshal(data, &result); err != nil {
		return result, err
	}
	return result, nil
}

// sameSchema compares canonical PostgreSQL catalog values without depending on JSON whitespace.
func sameSchema(expected, actual schemaSnapshot) bool {
	left, _ := json.Marshal(expected)
	right, _ := json.Marshal(actual)
	var a, b any
	_ = json.Unmarshal(left, &a)
	_ = json.Unmarshal(right, &b)
	return reflect.DeepEqual(a, b)
}

package postgres

import (
	"bytes"
	"context"
	"crypto/sha256"
	"embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"path"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jawimanagement/log-services/internal/application/bootstrap"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/riverqueue/river/rivermigrate"
)

// ErrNeedsMigration means the database is reachable but startup must install a schema version.
var ErrNeedsMigration = errors.New("service database needs migration")

//go:embed migrations/*.sql
var migrationFiles embed.FS

type migration struct {
	version  int
	name     string
	sql      string
	checksum string
}

type appliedMigration struct {
	version  int
	name     string
	checksum string
	snapshot schemaSnapshot
}

// embeddedMigrations loads ordered, checksummed SQL that ships inside the executable.
func embeddedMigrations() ([]migration, error) {
	names, err := migrationFiles.ReadDir("migrations")
	if err != nil {
		return nil, err
	}
	result := make([]migration, 0, len(names))
	for _, file := range names {
		if file.IsDir() || !strings.HasSuffix(file.Name(), ".sql") {
			continue
		}
		prefix, _, _ := strings.Cut(file.Name(), "_")
		version, err := strconv.Atoi(prefix)
		if err != nil || version != len(result)+1 {
			return nil, errors.New("embedded migration versions must be consecutive")
		}
		content, err := migrationFiles.ReadFile(path.Join("migrations", file.Name()))
		if err != nil {
			return nil, err
		}
		sum := sha256.Sum256(content)
		result = append(result, migration{version: version, name: file.Name(), sql: string(content), checksum: hex.EncodeToString(sum[:])})
	}
	return result, nil
}

// Prepare serializes startup, installs service and River schemas, and verifies readiness.
func (s *Store) Prepare(ctx context.Context, installing func()) (bootstrap.Report, error) {
	report := bootstrap.Report{AppliedVersions: []int{}}
	installingReported := false
	markInstalling := func() {
		if !installingReported {
			if installing != nil {
				installing()
			}
			installingReported = true
		}
	}
	// A dedicated lock session avoids exhausting the pool when several processes install concurrently.
	conn, err := pgx.ConnectConfig(ctx, s.pool.Config().ConnConfig.Copy())
	if err != nil {
		return report, databaseError("open migration coordinator", err)
	}
	defer func() {
		closeContext, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = conn.Close(closeContext) // Disconnect always releases the session advisory lock.
	}()
	if _, err := conn.Exec(ctx, "SELECT pg_advisory_lock(hashtextextended(current_database() || ':' || $1, 0))", "log-services:"+s.schema); err != nil {
		return report, databaseError("acquire migration lock", err)
	}

	var historyExists bool
	if err := conn.QueryRow(ctx, "SELECT to_regclass($1) IS NOT NULL",
		pgx.Identifier{s.schema, "log_service_schema_migrations"}.Sanitize()).Scan(&historyExists); err != nil {
		return report, databaseError("inspect service installation", err)
	}
	if !historyExists {
		markInstalling()
	}

	if _, err := conn.Exec(ctx, "CREATE SCHEMA IF NOT EXISTS "+pgx.Identifier{s.schema}.Sanitize()); err != nil {
		return report, databaseError("create service schema", err)
	}
	if _, err := conn.Exec(ctx, `CREATE TABLE IF NOT EXISTS log_service_schema_migrations (
  version integer PRIMARY KEY, name text NOT NULL, checksum text NOT NULL,
  schema_snapshot jsonb NOT NULL, applied_at timestamptz NOT NULL DEFAULT now()
 )`); err != nil {
		return report, databaseError("initialize migration history", err)
	}

	history, err := s.history(ctx, conn)
	if err != nil {
		return report, err
	}
	if len(history) == 0 {
		current, err := snapshot(ctx, conn, s.schema)
		if err != nil {
			return report, err
		}
		if len(current.Columns) > 0 {
			return report, errors.New("unversioned service tables exist; initialization requires a clean service schema")
		}
	}
	if len(history) > 0 {
		latest := history[len(history)-1]
		current, err := snapshot(ctx, conn, s.schema)
		if err != nil {
			return report, err
		}
		if !sameSchema(latest.snapshot, current) {
			markInstalling()
			if err := s.repair(ctx, conn, latest.snapshot); err != nil {
				return report, err
			}
			report.Repaired = true
		}
	}

	for _, change := range s.migrations[len(history):] {
		markInstalling()
		tx, err := conn.Begin(ctx)
		if err != nil {
			return report, databaseError("begin service migration", err)
		}
		if _, err = tx.Exec(ctx, change.sql); err == nil {
			var current schemaSnapshot
			current, err = snapshot(ctx, conn, s.schema)
			if err == nil && len(current.Columns) != len(tablesAtVersion(change.version)) {
				err = errors.New("migration did not create all required tables")
			}
			if err == nil {
				data, _ := json.Marshal(current)
				_, err = tx.Exec(ctx, "INSERT INTO log_service_schema_migrations(version,name,checksum,schema_snapshot) VALUES ($1,$2,$3,$4)",
					change.version, change.name, change.checksum, data)
			}
		}
		if err != nil {
			_ = tx.Rollback(context.Background())
			return report, databaseError(fmt.Sprintf("apply service migration %d", change.version), err)
		}
		if err := tx.Commit(ctx); err != nil {
			return report, databaseError("commit service migration", err)
		}
		report.AppliedVersions = append(report.AppliedVersions, change.version)
	}

	river, err := s.riverMigrator()
	if err != nil {
		return report, err
	}
	validation, err := river.Validate(ctx)
	if err != nil {
		return report, databaseError("inspect River migrations", err)
	}
	if !validation.OK {
		markInstalling()
		result, err := river.Migrate(ctx, rivermigrate.DirectionUp, nil)
		if err != nil {
			return report, databaseError("apply River migrations", err)
		}
		report.RiverApplied = len(result.Versions)
	}
	if err := s.verify(ctx, conn); err != nil {
		return report, err
	}
	if err := conn.QueryRow(ctx, "SELECT enabled FROM log_service_control WHERE singleton").Scan(&report.Enabled); err != nil {
		return report, databaseError("read service control", err)
	}
	report.Version = s.migrations[len(s.migrations)-1].version
	return report, nil
}

// history rejects edited migrations, missing history and executables older than the database.
func (s *Store) history(ctx context.Context, conn *pgx.Conn) ([]appliedMigration, error) {
	rows, err := conn.Query(ctx, "SELECT version,name,checksum,schema_snapshot FROM log_service_schema_migrations ORDER BY version")
	if err != nil {
		return nil, databaseError("read migration history", err)
	}
	defer rows.Close()
	var history []appliedMigration
	for rows.Next() {
		var record appliedMigration
		var raw []byte
		if err := rows.Scan(&record.version, &record.name, &record.checksum, &raw); err != nil {
			return nil, err
		}
		if record.version != len(history)+1 || record.version > len(s.migrations) {
			return nil, errors.New("database migration history is incompatible with this executable")
		}
		change := s.migrations[record.version-1]
		if record.name != change.name || record.checksum != change.checksum {
			return nil, fmt.Errorf("migration %d checksum differs from the installed version", record.version)
		}
		if err := json.Unmarshal(raw, &record.snapshot); err != nil {
			return nil, errors.New("invalid migration schema snapshot")
		}
		history = append(history, record)
	}
	if err := rows.Err(); err != nil {
		return nil, databaseError("read migration history", err)
	}
	return history, nil
}

// repair recreates missing owned objects transactionally and refuses incompatible existing definitions.
func (s *Store) repair(ctx context.Context, conn *pgx.Conn, expected schemaSnapshot) error {
	current, err := snapshot(ctx, conn, s.schema)
	if err != nil {
		return err
	}
	// Missing peer data may contain the only acknowledged copy. Never call an empty replacement recovered.
	for _, table := range append(append(append(append(append(append([]string{}, peerTables...), peerReceiverTables...), peerApplicationTables...), peerCloudTables...), peerSnapshotTables...), peerConfigTables...) {
		if _, required := expected.Columns[table]; required {
			if _, exists := current.Columns[table]; !exists {
				return errors.New("peer synchronization table missing; restore durable state from backup before restart")
			}
		}
	}
	tx, err := conn.Begin(ctx)
	if err != nil {
		return databaseError("begin schema repair", err)
	}
	defer tx.Rollback(context.Background())
	// This release's initial schema is explicitly idempotent. Future versions need an updated repair definition.
	if _, err := tx.Exec(ctx, s.migrations[0].sql); err != nil {
		return databaseError("restore service tables", err)
	}
	// Restore version 2 columns only when they belong to the already committed snapshot.
	if bytes.Contains(expected.Columns["log_service_log_receipts"], []byte(`"source_transaction"`)) {
		if _, err := tx.Exec(ctx, s.migrations[1].sql); err != nil {
			return databaseError("restore delivery group metadata", err)
		}
	}
	if _, installed := expected.Columns["log_service_peer_groups"]; installed {
		if _, err := tx.Exec(ctx, s.migrations[2].sql); err != nil {
			return databaseError("restore peer indexes and constraints", err)
		}
	}
	if _, installed := expected.Columns["log_service_peer_inbound_credentials"]; installed {
		if _, err := tx.Exec(ctx, s.migrations[3].sql); err != nil {
			return databaseError("restore peer receiver indexes and constraints", err)
		}
	}
	if _, installed := expected.Columns["log_service_peer_application_attempts"]; installed {
		if _, err := tx.Exec(ctx, s.migrations[4].sql); err != nil {
			return databaseError("restore incoming application schema", err)
		}
	}
	if bytes.Contains(expected.Columns["log_service_peer_forwarding"], []byte(`"endpoint_snapshot"`)) {
		if _, err := tx.Exec(ctx, s.migrations[5].sql); err != nil {
			return databaseError("restore peer forwarding schema", err)
		}
	}
	if _, installed := expected.Columns["log_service_peer_pulls"]; installed {
		if _, err := tx.Exec(ctx, s.migrations[6].sql); err != nil {
			return databaseError("restore cloud subscription schema", err)
		}
	}
	if _, installed := expected.Columns["log_service_peer_snapshots"]; installed {
		if _, err := tx.Exec(ctx, s.migrations[7].sql); err != nil {
			return databaseError("restore snapshot infrastructure", err)
		}
	}
	if _, installed := expected.Columns["log_service_peer_config_revisions"]; installed {
		if _, err := tx.Exec(ctx, s.migrations[8].sql); err != nil {
			return databaseError("restore peer configuration infrastructure", err)
		}
	}
	actual, err := snapshot(ctx, conn, s.schema)
	if err != nil {
		return err
	}
	for key, definition := range expected.Constraints {
		if _, exists := actual.Constraints[key]; exists {
			continue
		}
		table, name, _ := strings.Cut(key, ".")
		statement := "ALTER TABLE " + pgx.Identifier{s.schema, table}.Sanitize() + " ADD CONSTRAINT " + pgx.Identifier{name}.Sanitize() + " " + definition
		if _, err := tx.Exec(ctx, statement); err != nil {
			return databaseError("restore service constraint", err)
		}
	}
	actual, err = snapshot(ctx, conn, s.schema)
	if err != nil {
		return err
	}
	for name, definition := range expected.Indexes {
		if _, exists := actual.Indexes[name]; exists {
			continue
		}
		if _, err := tx.Exec(ctx, definition); err != nil {
			return databaseError("restore service index", err)
		}
	}
	actual, err = snapshot(ctx, conn, s.schema)
	if err != nil {
		return err
	}
	if !sameSchema(expected, actual) {
		return errors.New("service schema differs from its migration; repair was rolled back")
	}
	if err := tx.Commit(ctx); err != nil {
		return databaseError("commit schema repair", err)
	}
	return nil
}

// Verify checks connectivity, migration integrity and schema objects without changing them.
func (s *Store) Verify(ctx context.Context) error {
	conn, err := pgx.ConnectConfig(ctx, s.pool.Config().ConnConfig.Copy())
	if err != nil {
		return databaseError("connect schema verifier", err)
	}
	defer func() {
		closing, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = conn.Close(closing)
	}()
	return s.verify(ctx, conn)
}

// verify checks both owned tables and the pinned River schema before startup can proceed.
func (s *Store) verify(ctx context.Context, conn *pgx.Conn) error {
	var exists bool
	if err := conn.QueryRow(ctx, "SELECT to_regclass($1) IS NOT NULL", pgx.Identifier{s.schema, "log_service_schema_migrations"}.Sanitize()).Scan(&exists); err != nil {
		return databaseError("inspect migration history", err)
	}
	if !exists {
		return ErrNeedsMigration
	}
	history, err := s.history(ctx, conn)
	if err != nil {
		return err
	}
	if len(history) != len(s.migrations) {
		return ErrNeedsMigration
	}
	current, err := snapshot(ctx, conn, s.schema)
	if err != nil {
		return err
	}
	if !sameSchema(history[len(history)-1].snapshot, current) {
		return errors.New("service schema verification failed")
	}
	river, err := s.riverMigrator()
	if err != nil {
		return err
	}
	result, err := river.Validate(ctx)
	if err != nil {
		return databaseError("verify River migrations", err)
	}
	if !result.OK {
		return ErrNeedsMigration
	}
	for _, table := range []string{"river_migration", "river_job", "river_leader", "river_client", "river_client_queue", "river_queue"} {
		if err := conn.QueryRow(ctx, "SELECT to_regclass($1) IS NOT NULL", pgx.Identifier{s.schema, table}.Sanitize()).Scan(&exists); err != nil {
			return databaseError("verify River tables", err)
		}
		if !exists {
			return fmt.Errorf("River table %s is missing; its durable queue needs recovery", table)
		}
	}
	return nil
}

// riverMigrator uses River's supported migration runner with the configured schema.
func (s *Store) riverMigrator() (*rivermigrate.Migrator[pgx.Tx], error) {
	migrator, err := rivermigrate.New(riverpgxv5.New(s.pool), &rivermigrate.Config{
		Schema: s.schema, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		return nil, errors.New("cannot initialize River migrations")
	}
	return migrator, nil
}

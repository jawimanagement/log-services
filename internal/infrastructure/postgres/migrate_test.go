package postgres

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jawimanagement/log-services/internal/infrastructure/config"
	"github.com/joho/godotenv"
)

// testStore isolates integration checks in a schema discarded after the test.
func testStore(t *testing.T) (*Store, context.Context) {
	t.Helper()
	file := os.Getenv("LOG_SERVICE_TEST_ENV_FILE")
	if file == "" {
		t.Skip("set LOG_SERVICE_TEST_ENV_FILE to run local PostgreSQL integration tests")
	}
	file, err := filepath.Abs(file)
	if err != nil {
		t.Fatal(err)
	}
	values, err := godotenv.Read(file)
	if err != nil {
		t.Fatal("cannot read test environment file")
	}
	settings, err := config.Load(func(key string) string { return values[key] })
	if err != nil {
		t.Fatal(err)
	}
	if settings.Database.Host != "127.0.0.1" && settings.Database.Host != "localhost" {
		t.Fatal("integration tests require local PostgreSQL")
	}
	random := make([]byte, 10)
	if _, err := rand.Read(random); err != nil {
		t.Fatal(err)
	}
	settings.Database.Schema = "log_test_" + hex.EncodeToString(random)
	settings.Database.MaxConnections = 1
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	store, err := Open(ctx, settings.Database)
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), 10*time.Second)
		defer stop()
		if _, err := store.pool.Exec(cleanup, "DROP SCHEMA IF EXISTS "+pgx.Identifier{settings.Database.Schema}.Sanitize()+" CASCADE"); err != nil {
			t.Error(err)
		}
		store.Close()
		cancel()
	})
	return store, ctx
}

// TestMigrationsFreshRepeatAndRepair verifies fresh install, saved controls and missing-table recovery.
func TestMigrationsFreshRepeatAndRepair(t *testing.T) {
	store, ctx := testStore(t)
	if !errors.Is(store.Verify(ctx), ErrNeedsMigration) {
		t.Fatal("empty schema was considered ready")
	}
	installs := 0
	report, err := store.Prepare(ctx, func() { installs++ })
	if err != nil {
		t.Fatal(err)
	}
	if report.Version != len(store.migrations) || len(report.AppliedVersions) != len(store.migrations) || report.RiverApplied == 0 || report.Enabled || installs == 0 {
		t.Fatalf("unexpected first install: %+v", report)
	}
	if err := store.Verify(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := store.pool.Exec(ctx, "UPDATE log_service_control SET enabled=true"); err != nil {
		t.Fatal(err)
	}
	report, err = store.Prepare(ctx, func() { t.Fatal("an up-to-date schema entered installing") })
	if err != nil {
		t.Fatal(err)
	}
	if !report.Enabled || report.Repaired || len(report.AppliedVersions) != 0 || report.RiverApplied != 0 {
		t.Fatalf("repeat install changed state: %+v", report)
	}
	if _, err := store.pool.Exec(ctx, "DROP TABLE log_service_worker_heartbeats"); err != nil {
		t.Fatal(err)
	}
	report, err = store.Prepare(ctx, func() {})
	if err != nil {
		t.Fatal(err)
	}
	if !report.Repaired || !report.Enabled {
		t.Fatalf("repair failed to preserve operator state: %+v", report)
	}
	// Constraint restoration matters when a missing table was dropped with its inbound references.
	if _, err := store.pool.Exec(ctx, "DROP TABLE log_service_deliveries CASCADE"); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Prepare(ctx, func() {}); err != nil {
		t.Fatal(err)
	}
	if err := store.Verify(ctx); err != nil {
		t.Fatal(err)
	}
}

// TestMigrationsConcurrentUsesOneHistory proves separate installers cooperate even with a one-connection pool.
func TestMigrationsConcurrentUsesOneHistory(t *testing.T) {
	store, ctx := testStore(t)
	results := make(chan error, 2)
	for range 2 {
		go func() { _, err := store.Prepare(ctx, func() {}); results <- err }()
	}
	for range 2 {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	var count int
	if err := store.pool.QueryRow(ctx, "SELECT count(*) FROM log_service_schema_migrations").Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != len(store.migrations) {
		t.Fatalf("expected one committed migration, got %d", count)
	}
}

// TestFailedMigrationRollsBack verifies a failure leaves neither its schema objects nor its history entry.
func TestFailedMigrationRollsBack(t *testing.T) {
	store, ctx := testStore(t)
	if _, err := store.Prepare(ctx, func() {}); err != nil {
		t.Fatal(err)
	}
	store.migrations = append(store.migrations, migration{
		version: len(store.migrations) + 1, name: "0003_failure.sql", checksum: "test", sql: "CREATE TABLE failed_install(id integer); SELECT definitely_missing_function();",
	})
	if _, err := store.Prepare(ctx, func() {}); err == nil {
		t.Fatal("bad migration succeeded")
	}
	var exists bool
	if err := store.pool.QueryRow(ctx, "SELECT to_regclass($1) IS NOT NULL", pgx.Identifier{store.schema, "failed_install"}.Sanitize()).Scan(&exists); err != nil {
		t.Fatal(err)
	}
	if exists {
		t.Fatal("failed migration table was committed")
	}
	var count int
	if err := store.pool.QueryRow(ctx, "SELECT count(*) FROM log_service_schema_migrations").Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != len(store.migrations)-1 {
		t.Fatal("failed migration was recorded as applied")
	}
}

// TestSchemaDriftAndChecksumAreRejected protects existing data from an automatic destructive rebuild.
func TestSchemaDriftAndChecksumAreRejected(t *testing.T) {
	store, ctx := testStore(t)
	if _, err := store.Prepare(ctx, func() {}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.pool.Exec(ctx, "ALTER TABLE log_service_worker_heartbeats ADD COLUMN unexpected text"); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Prepare(ctx, func() {}); err == nil {
		t.Fatal("unrecognized schema change was accepted")
	}
	store.migrations[0].checksum = "edited"
	if err := store.Verify(ctx); err == nil || !strings.Contains(err.Error(), "checksum") {
		t.Fatalf("expected checksum error, got %v", err)
	}
}

// TestReservedCredentialsRoundTrip verifies a generated connection URL preserves special characters.
func TestReservedCredentialsRoundTrip(t *testing.T) {
	settings := config.Database{Host: "::1", Port: 5432, Name: "service/test", User: "user@role", Password: "secret:/?#@",
		Schema: "public", SSLMode: "disable", MaxConnections: 1, ConnectTimeout: time.Second}
	cfg, err := connectionConfig(settings)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.ConnConfig.Password != settings.Password || cfg.ConnConfig.Database != settings.Name || cfg.ConnConfig.User != settings.User {
		t.Fatal("reserved credential characters changed in connection parsing")
	}
}

// TestMigrationLockTimeout verifies an interrupted installer can retry after another installer exits.
func TestMigrationLockTimeout(t *testing.T) {
	store, ctx := testStore(t)
	blocker, err := pgx.ConnectConfig(ctx, store.pool.Config().ConnConfig.Copy())
	if err != nil {
		t.Fatal(err)
	}
	defer blocker.Close(context.Background())
	if _, err := blocker.Exec(ctx, "SELECT pg_advisory_lock(hashtextextended(current_database() || ':' || $1,0))", "log-services:"+store.schema); err != nil {
		t.Fatal(err)
	}
	waiting, cancel := context.WithTimeout(ctx, 30*time.Millisecond)
	defer cancel()
	if _, err := store.Prepare(waiting, func() {}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected bounded lock wait, got %v", err)
	}
	if err := blocker.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Prepare(ctx, func() {}); err != nil {
		t.Fatalf("installation failed after lock release: %v", err)
	}
}

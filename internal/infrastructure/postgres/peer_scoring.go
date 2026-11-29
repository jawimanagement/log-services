package postgres

import (
	"context"
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
)

//go:embed peer_scoring/0001_receipts.sql
var peerScoringSQL string

//go:embed peer_scoring/0002_local_capture.sql
var peerLocalCaptureSQL string

//go:embed peer_scoring/0003_incoming_application.sql
var peerApplicationSQL string

//go:embed peer_scoring/0004_snapshot_baselines.sql
var peerSnapshotSQL string

//go:embed peer_scoring/0005_authority_registry.sql
var peerAuthoritySQL string

// peerScoringChanges lists every committed metadata version in installation order.
var peerScoringChanges = []string{peerScoringSQL, peerLocalCaptureSQL, peerApplicationSQL, peerSnapshotSQL, peerAuthoritySQL}

var peerScoringTables = []string{"log_service_peer_apply_receipts", "log_service_peer_ownership", "log_service_peer_streams"}
var peerLocalTables = []string{"log_service_peer_local_control", "log_service_peer_bindings", "log_service_peer_local_grants", "log_service_peer_field_policy", "log_service_peer_local_groups", "log_service_peer_local_facts"}

var peerApplyTables = []string{"log_service_peer_apply_context", "log_service_peer_apply_permits", "log_service_peer_effects"}
var peerBaselineTables = []string{"log_service_peer_snapshot_receipts", "log_service_peer_snapshot_permits"}
var peerAuthorityTables = []string{"log_service_peer_authorities"}

// peerScoringTablesAtVersion preserves intermediate snapshots during forward-only upgrades.
func peerScoringTablesAtVersion(version int) []string {
	tables := append([]string{}, peerScoringTables...)
	if version >= 2 {
		tables = append(tables, peerLocalTables...)
	}
	if version >= 3 {
		tables = append(tables, peerApplyTables...)
	}
	if version >= 4 {
		tables = append(tables, peerBaselineTables...)
	}
	if version >= 5 {
		tables = append(tables, peerAuthorityTables...)
	}
	return tables
}

// peerScoringSnapshot verifies tables plus the source guard routines and triggers; missing guards must block startup.
func peerScoringSnapshot(ctx context.Context, conn *pgx.Conn, schema string) (schemaSnapshot, error) {
	result, err := snapshotTables(ctx, conn, schema, peerScoringTablesAtVersion(len(peerScoringChanges)))
	if err != nil {
		return result, err
	}
	var raw []byte
	err = conn.QueryRow(ctx, `SELECT jsonb_build_object(
 'routines',coalesce((SELECT jsonb_object_agg(p.proname,pg_get_functiondef(p.oid)) FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace WHERE n.nspname=$1 AND p.proname LIKE 'log_service_peer_%'),'{}'),
 'triggers',coalesce((SELECT jsonb_object_agg(c.relname||'.'||t.tgname,t.tgenabled::text||':'||pg_get_triggerdef(t.oid)) FROM pg_trigger t JOIN pg_class c ON c.oid=t.tgrelid JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=$1 AND NOT t.tgisinternal AND t.tgname LIKE 'log_service_peer_%'),'{}'))`, schema).Scan(&raw)
	if err != nil {
		return result, databaseError("inspect peer guards", err)
	}
	var objects struct {
		Routines map[string]string
		Triggers map[string]string
	}
	if err := json.Unmarshal(raw, &objects); err != nil {
		return result, err
	}
	if len(objects.Routines) > 0 {
		result.Routines = objects.Routines
	}
	if len(objects.Triggers) > 0 {
		result.Triggers = objects.Triggers
	}
	return result, nil
}

// PreparePeerScoring installs only service-owned scoring metadata, with peer mode still disabled.
// Supply an idle dedicated connection; business models remain owned by scoring-entities/BE.
func PreparePeerScoring(ctx context.Context, conn *pgx.Conn, schema string) error {
	return preparePeerScoringVersions(ctx, conn, schema, peerScoringChanges)
}

// preparePeerApplication installs only the service-owned source infrastructure when the apply role is enabled.
// It does not install business models, enable source guards, assign owners or claim a baseline.
func (s *Store) preparePeerApplication(ctx context.Context) error {
	var ready bool
	if err := s.pool.QueryRow(ctx, "SELECT to_regclass('log_service_source_changes') IS NOT NULL AND to_regclass('logs') IS NOT NULL AND to_regprocedure('log_service_capture_change()') IS NOT NULL").Scan(&ready); err != nil {
		return err
	}
	if !ready {
		return errors.New("install scoring-owned business/audit migrations before enabling peer application")
	}
	conn, err := s.pool.Acquire(ctx)
	if err != nil {
		return err
	}
	defer conn.Release()
	return PreparePeerScoring(ctx, conn.Conn(), s.schema)
}

// verifyOptionalPeer checks installed source capture guards on runtime startup without installing metadata.
// Databases without the optional local journal retain the existing database-delivery path.
func (s *Store) verifyOptionalPeer(ctx context.Context) error {
	conn, err := s.pool.Acquire(ctx)
	if err != nil {
		return err
	}
	defer conn.Release()
	var exists bool
	if err := conn.QueryRow(ctx, "SELECT to_regclass($1) IS NOT NULL", pgx.Identifier{s.schema, "log_service_peer_local_groups"}.Sanitize()).Scan(&exists); err != nil || !exists {
		return err
	}
	var version int
	var checksum string
	var raw []byte
	if err := conn.QueryRow(ctx, "SELECT version,checksum,schema_snapshot FROM log_service_peer_schema ORDER BY version DESC LIMIT 1").Scan(&version, &checksum, &raw); err != nil {
		return err
	}
	if version < 2 || version > len(peerScoringChanges) {
		return errors.New("local peer capture metadata needs a compatible executable/migration")
	}
	sum := sha256.Sum256([]byte(peerScoringChanges[version-1]))
	if checksum != hex.EncodeToString(sum[:]) {
		return errors.New("local peer capture metadata needs a compatible executable/migration")
	}
	var expected schemaSnapshot
	if err := json.Unmarshal(raw, &expected); err != nil {
		return err
	}
	actual, err := peerScoringSnapshot(ctx, conn.Conn(), s.schema)
	if err != nil {
		return err
	}
	if !sameSchema(expected, actual) {
		return errors.New("peer scoring ownership guards differ from installed metadata")
	}
	// Version 5 adds the new-record provisioning trigger, which must run before every capture trigger.
	required := []string{"log_service_peer_capture"}
	if version >= 5 {
		required = append(required, "log_service_peer_bind")
	}
	var uncovered bool
	if err := conn.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM (SELECT DISTINCT entity_kind FROM log_service_peer_field_policy) p JOIN pg_class c ON c.relname=p.entity_kind JOIN pg_namespace n ON n.oid=c.relnamespace CROSS JOIN unnest($2::text[]) r(name) WHERE n.nspname=$1 AND NOT EXISTS(SELECT 1 FROM pg_trigger t WHERE t.tgrelid=c.oid AND t.tgname=r.name AND t.tgenabled='O'))`, s.schema, required).Scan(&uncovered); err != nil {
		return err
	}
	if uncovered {
		return errors.New("business tables require verified ownership capture triggers before peer startup")
	}
	return nil
}

// preparePeerScoringVersions serializes and verifies every committed metadata version before upgrading.
func preparePeerScoringVersions(ctx context.Context, conn *pgx.Conn, schema string, changes []string) error {
	if schema == "" {
		return errors.New("scoring metadata schema is required")
	}
	tx, err := conn.Begin(ctx)
	if err != nil {
		return databaseError("begin peer scoring install", err)
	}
	defer func() {
		closing, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = tx.Rollback(closing)
	}()
	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(684261935)"); err != nil {
		return databaseError("lock scoring writes for peer metadata installation", err)
	}
	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended(current_database() || ':' || $1,0))", "peer-scoring:"+schema); err != nil {
		return databaseError("lock peer scoring install", err)
	}
	if _, err := tx.Exec(ctx, "SELECT set_config('search_path',$1,true)", pgx.Identifier{schema}.Sanitize()); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `CREATE TABLE IF NOT EXISTS log_service_peer_schema(version integer PRIMARY KEY,checksum text NOT NULL,schema_snapshot jsonb NOT NULL,installed_at timestamptz NOT NULL DEFAULT now())`); err != nil {
		return databaseError("create peer scoring history", err)
	}
	rows, err := tx.Query(ctx, "SELECT version,checksum,schema_snapshot FROM log_service_peer_schema ORDER BY version")
	if err != nil {
		return err
	}
	var expected schemaSnapshot
	count := 0
	for rows.Next() {
		var version int
		var checksum string
		var raw []byte
		if err := rows.Scan(&version, &checksum, &raw); err != nil {
			rows.Close()
			return err
		}
		count++
		if version != count || version > len(changes) {
			rows.Close()
			return errors.New("peer scoring migration history incompatible with executable")
		}
		sum := sha256.Sum256([]byte(changes[version-1]))
		if checksum != hex.EncodeToString(sum[:]) {
			rows.Close()
			return errors.New("peer scoring migration checksum mismatch")
		}
		// Decode each version into a fresh value: json.Unmarshal merges maps, and a forward migration may drop objects.
		expected = schemaSnapshot{}
		if err := json.Unmarshal(raw, &expected); err != nil {
			rows.Close()
			return err
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	actual, err := peerScoringSnapshot(ctx, conn, schema)
	if err != nil {
		return err
	}
	if count > 0 {
		if !sameSchema(expected, actual) {
			return errors.New("peer scoring metadata drift; restore receipts/ownership/guards before restart")
		}
	} else if len(actual.Columns) > 0 || len(actual.Routines) > 0 || len(actual.Triggers) > 0 {
		return errors.New("unversioned peer scoring metadata requires explicit recovery")
	}
	for i := count; i < len(changes); i++ {
		if _, err := tx.Exec(ctx, changes[i]); err != nil {
			return databaseError("install peer scoring metadata", err)
		}
		actual, err = peerScoringSnapshot(ctx, conn, schema)
		if err != nil {
			return err
		}
		if len(actual.Columns) != len(peerScoringTablesAtVersion(i+1)) {
			return errors.New("incomplete peer scoring installation")
		}
		raw, err := json.Marshal(actual)
		if err != nil {
			return err
		}
		sum := sha256.Sum256([]byte(changes[i]))
		if _, err := tx.Exec(ctx, "INSERT INTO log_service_peer_schema(version,checksum,schema_snapshot) VALUES($1,$2,$3)", i+1, hex.EncodeToString(sum[:]), raw); err != nil {
			return err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return databaseError("commit peer scoring install", err)
	}
	return nil
}

// InstallPeerMetadata installs or upgrades service-owned scoring metadata and returns the installed version.
// It never enables source guards, assigns owners or binds records. Run it with the scoring schema owner,
// because creating guard triggers on business tables requires table ownership.
func (s *Store) InstallPeerMetadata(ctx context.Context) (int, error) {
	if err := s.preparePeerApplication(ctx); err != nil {
		return 0, err
	}
	var version int
	err := s.pool.QueryRow(ctx, "SELECT max(version) FROM log_service_peer_schema").Scan(&version)
	return version, err
}

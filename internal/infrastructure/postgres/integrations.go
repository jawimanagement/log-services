package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jawimanagement/log-services/internal/application/integrations"
)

// EnsureSource registers the installation's stable identity without marking baseline capture complete.
func (s *Store) EnsureSource(ctx context.Context, id, name string) error {
	_, err := s.pool.Exec(ctx, `INSERT INTO log_service_sources(id,name) VALUES($1,$2) ON CONFLICT(id) DO NOTHING`, id, name)
	if err != nil {
		return databaseError("register scoring source", err)
	}
	return nil
}

// LoadIntegration returns one active revision scoped to the configured scoring installation.
func (s *Store) LoadIntegration(ctx context.Context, source, id string) (integrations.Stored, error) {
	var result integrations.Stored
	err := s.pool.QueryRow(ctx, `SELECT d.id,d.name,d.enabled,r.id,r.revision_number,r.host,r.port,r.database_name,r.username,r.tls_mode,r.connect_timeout_secs,r.max_attempts,r.initial_delay_secs,r.max_delay_secs,r.password_ciphertext,
 ARRAY(SELECT table_name FROM log_service_database_tables WHERE revision_id=r.id ORDER BY table_name)
 FROM log_service_external_databases d JOIN log_service_database_revisions r ON r.id=d.current_revision_id AND r.database_id=d.id WHERE d.id=$1 AND d.source_id=$2`, id, source).Scan(
		&result.ID, &result.Name, &result.Enabled, &result.RevisionID, &result.RevisionNumber, &result.Host, &result.Port, &result.DatabaseName, &result.Username, &result.TLSMode, &result.ConnectTimeoutSecs, &result.MaxAttempts, &result.InitialDelaySecs, &result.MaxDelaySecs, &result.Ciphertext, &result.Tables)
	if errors.Is(err, pgx.ErrNoRows) {
		return result, &integrations.Error{Status: 404, Code: "NOT_FOUND", Message: "Database integration not found"}
	}
	if err != nil {
		return result, databaseError("read database integration", err)
	}
	result.PasswordSet = len(result.Ciphertext) > 0
	return result, nil
}

// RecordTest persists safe diagnostics and a keyed fingerprint, never submitted plaintext credentials.
func (s *Store) RecordTest(ctx context.Context, test integrations.TestRecord) error {
	outcome := "failed"
	if test.Passed {
		outcome = "passed"
	}
	_, err := s.pool.Exec(ctx, `INSERT INTO log_service_database_connection_tests(id,source_id,fingerprint,outcome,error_code,error_message,expires_at) VALUES($1,$2,$3,$4,nullif($5,''),$6,$7)`, test.ID, test.SourceID, test.Fingerprint, outcome, test.ErrorCode, test.Message, test.ExpiresAt)
	if err != nil {
		return databaseError("record connection test", err)
	}
	return nil
}

// SaveIntegration consumes its test and switches revisions in one transaction, preserving old work.
func (s *Store) SaveIntegration(ctx context.Context, revision integrations.Revision) (integrations.Detail, error) {
	input := revision.Settings
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return integrations.Detail{}, databaseError("begin integration save", err)
	}
	defer func() {
		rollback, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = tx.Rollback(rollback)
	}()
	number := 1
	if input.ID != "" {
		var current string
		err = tx.QueryRow(ctx, `SELECT d.current_revision_id,r.revision_number FROM log_service_external_databases d JOIN log_service_database_revisions r ON r.id=d.current_revision_id WHERE d.id=$1 AND d.source_id=$2 FOR UPDATE OF d`, input.ID, revision.SourceID).Scan(&current, &number)
		if errors.Is(err, pgx.ErrNoRows) {
			return integrations.Detail{}, &integrations.Error{Status: 404, Code: "NOT_FOUND", Message: "Database integration not found"}
		}
		if err != nil {
			return integrations.Detail{}, databaseError("lock integration", err)
		}
		if current != input.BaseRevisionID {
			return integrations.Detail{}, &integrations.Error{Status: 409, Code: "REVISION_CHANGED", Message: "Integration changed. Reload it before saving"}
		}
		var busy bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM log_service_database_bootstraps WHERE database_id=$1 AND status IN ('copying','catching_up'))`, input.ID).Scan(&busy); err != nil {
			return integrations.Detail{}, err
		}
		if busy {
			return integrations.Detail{}, &integrations.Error{Status: 409, Code: "BOOTSTRAP_BUSY", Message: "Wait for initialization to finish before editing this integration"}
		}
		number++
	}
	proof, err := tx.Exec(ctx, `UPDATE log_service_database_connection_tests SET consumed_at=clock_timestamp() WHERE id=$1 AND source_id=$2 AND fingerprint=$3 AND outcome='passed' AND consumed_at IS NULL AND expires_at>clock_timestamp()`, revision.TestID, revision.SourceID, revision.Fingerprint)
	if err != nil {
		return integrations.Detail{}, databaseError("consume connection test", err)
	}
	if proof.RowsAffected() != 1 {
		return integrations.Detail{}, &integrations.Error{Status: 409, Code: "CONNECTION_TEST_REQUIRED", Message: "Run a new successful connection test for these exact settings"}
	}
	if input.ID == "" {
		input.ID = integrations.NewID()
		_, err = tx.Exec(ctx, `INSERT INTO log_service_external_databases(id,source_id,name,current_revision_id)VALUES($1,$2,$3,$4)`, input.ID, revision.SourceID, input.Name, revision.RevisionID)
		if err != nil {
			return integrations.Detail{}, databaseError("create database integration", err)
		}
	}
	_, err = tx.Exec(ctx, `INSERT INTO log_service_database_revisions(id,database_id,revision_number,host,port,database_name,username,password_ciphertext,tls_mode,connect_timeout_secs,max_attempts,initial_delay_secs,max_delay_secs,connection_test_id)
 VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)`, revision.RevisionID, input.ID, number, input.Host, input.Port, input.DatabaseName, input.Username, revision.Ciphertext, input.TLSMode, input.ConnectTimeoutSecs, input.MaxAttempts, input.InitialDelaySecs, input.MaxDelaySecs, revision.TestID)
	if err != nil {
		return integrations.Detail{}, databaseError("save database revision", err)
	}
	for _, table := range input.Tables {
		if _, err = tx.Exec(ctx, `INSERT INTO log_service_database_tables(revision_id,schema_name,table_name)VALUES($1,$2,$3)`, revision.RevisionID, revision.SourceSchema, table); err != nil {
			return integrations.Detail{}, databaseError("save selected table", err)
		}
	}
	_, err = tx.Exec(ctx, `UPDATE log_service_external_databases SET name=$1,enabled=false,current_revision_id=$2,updated_at=now() WHERE id=$3`, input.Name, revision.RevisionID, input.ID)
	if err != nil {
		return integrations.Detail{}, databaseError("select database revision", err)
	}
	_, err = tx.Exec(ctx, `INSERT INTO log_service_database_bootstraps(database_id,revision_id)VALUES($1,$2) ON CONFLICT(database_id) DO UPDATE SET revision_id=excluded.revision_id,status='required',started_at=NULL,completed_at=NULL,last_error_code=NULL,last_error_message=NULL`, input.ID, revision.RevisionID)
	if err != nil {
		return integrations.Detail{}, databaseError("request database bootstrap", err)
	}
	if err = tx.Commit(ctx); err != nil {
		return integrations.Detail{}, databaseError("commit database integration", err)
	}
	stored, err := s.LoadIntegration(ctx, revision.SourceID, input.ID)
	return stored.Detail, err
}

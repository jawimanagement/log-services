-- PostgreSQL service database. River owns its own job tables and migrations.

CREATE TABLE IF NOT EXISTS log_service_sources (
    id char(26) PRIMARY KEY,
    name text NOT NULL,
    initialized_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS log_service_database_connection_tests (
    id char(26) PRIMARY KEY,
    source_id char(26) NOT NULL REFERENCES log_service_sources(id),
    fingerprint text NOT NULL,
    outcome text NOT NULL CHECK (outcome IN ('passed', 'failed')),
    error_code text,
    error_message text,
    checked_at timestamptz NOT NULL DEFAULT now(),
    expires_at timestamptz NOT NULL,
    consumed_at timestamptz,
    CHECK (expires_at > checked_at),
    CHECK (consumed_at IS NULL OR outcome = 'passed')
);

CREATE TABLE IF NOT EXISTS log_service_external_databases (
    id char(26) PRIMARY KEY,
    source_id char(26) NOT NULL REFERENCES log_service_sources(id),
    name text NOT NULL,
    enabled boolean NOT NULL DEFAULT false,
    current_revision_id char(26) NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS log_service_database_revisions (
    id char(26) PRIMARY KEY,
    database_id char(26) NOT NULL REFERENCES log_service_external_databases(id),
    revision_number integer NOT NULL CHECK (revision_number >= 1),
    host text NOT NULL,
    port integer NOT NULL DEFAULT 5432 CHECK (port BETWEEN 1 AND 65535),
    database_name text NOT NULL,
    username text NOT NULL,
    password_ciphertext bytea NOT NULL,
    tls_mode text NOT NULL CHECK (tls_mode IN ('disable', 'verify-full')),
    connect_timeout_secs integer NOT NULL DEFAULT 10 CHECK (connect_timeout_secs >= 1),
    max_attempts integer NOT NULL DEFAULT 3 CHECK (max_attempts >= 1),
    initial_delay_secs integer NOT NULL DEFAULT 5 CHECK (initial_delay_secs >= 1),
    max_delay_secs integer NOT NULL DEFAULT 300 CHECK (max_delay_secs >= initial_delay_secs),
    connection_test_id char(26) NOT NULL UNIQUE REFERENCES log_service_database_connection_tests(id),
    created_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (database_id, revision_number),
    UNIQUE (database_id, id)
);

-- Deferral permits creating a destination and its first revision in one transaction.
DO $migration$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = 'log_service_external_databases'::regclass
          AND conname = 'log_service_current_revision_fk'
    ) THEN
        ALTER TABLE log_service_external_databases
            ADD CONSTRAINT log_service_current_revision_fk
            FOREIGN KEY (id, current_revision_id)
            REFERENCES log_service_database_revisions(database_id, id)
            DEFERRABLE INITIALLY DEFERRED;
    END IF;
END
$migration$;

CREATE TABLE IF NOT EXISTS log_service_database_tables (
    revision_id char(26) NOT NULL REFERENCES log_service_database_revisions(id),
    schema_name text NOT NULL DEFAULT 'public',
    table_name text NOT NULL,
    PRIMARY KEY (revision_id, schema_name, table_name)
);

CREATE TABLE IF NOT EXISTS log_service_database_bootstraps (
    database_id char(26) PRIMARY KEY REFERENCES log_service_external_databases(id),
    revision_id char(26) NOT NULL,
    status text NOT NULL DEFAULT 'required'
        CHECK (status IN ('required', 'copying', 'catching_up', 'ready', 'failed')),
    started_at timestamptz,
    completed_at timestamptz,
    last_error_code text,
    last_error_message text,
    FOREIGN KEY (database_id, revision_id)
        REFERENCES log_service_database_revisions(database_id, id)
);

CREATE TABLE IF NOT EXISTS log_service_log_receipts (
    id char(26) PRIMARY KEY,
    source_id char(26) NOT NULL REFERENCES log_service_sources(id),
    sequence bigint GENERATED ALWAYS AS IDENTITY UNIQUE,
    log_id char(26) NOT NULL,
    source_created_at double precision NOT NULL,
    reference_table text NOT NULL,
    reference_column text NOT NULL,
    reference_value text NOT NULL,
    audit_snapshot jsonb NOT NULL,
    change_operation text CHECK (change_operation IN ('upsert', 'delete')),
    change_schema text,
    change_row jsonb,
    change_captured_at timestamptz,
    status text NOT NULL DEFAULT 'pending'
        CHECK (status IN ('pending', 'completed', 'ignored')),
    ignore_reason text CHECK (ignore_reason IN ('historical_baseline', 'unselected_table')),
    received_at timestamptz NOT NULL DEFAULT now(),
    completed_at timestamptz,
    source_acknowledged_at timestamptz,
    UNIQUE (source_id, log_id),
    CHECK (coalesce(audit_snapshot->>'status', '') = 'success'),
    CHECK (
        (status = 'ignored' AND ignore_reason IS NOT NULL) OR
        (status <> 'ignored' AND ignore_reason IS NULL)
    ),
    CHECK (
        status = 'ignored' OR
        (change_operation IS NOT NULL AND change_schema IS NOT NULL AND change_captured_at IS NOT NULL)
    ),
    CHECK (change_operation <> 'upsert' OR change_row IS NOT NULL),
    CHECK (change_operation <> 'delete' OR change_row IS NULL),
    CHECK (
        (status = 'pending' AND completed_at IS NULL AND source_acknowledged_at IS NULL) OR
        (status <> 'pending' AND completed_at IS NOT NULL)
    )
);

CREATE INDEX IF NOT EXISTS log_service_unacknowledged_idx
    ON log_service_log_receipts(sequence)
    WHERE status IN ('completed', 'ignored') AND source_acknowledged_at IS NULL;

CREATE INDEX IF NOT EXISTS log_service_record_order_idx
    ON log_service_log_receipts(source_id, reference_table, reference_column, reference_value, sequence);

CREATE TABLE IF NOT EXISTS log_service_deliveries (
    id char(26) PRIMARY KEY,
    receipt_id char(26) NOT NULL REFERENCES log_service_log_receipts(id),
    database_id char(26) NOT NULL REFERENCES log_service_external_databases(id),
    revision_id char(26) NOT NULL,
    status text NOT NULL DEFAULT 'queued'
        CHECK (status IN ('queued', 'processing', 'retry_waiting', 'succeeded', 'needs_attention')),
    retry_cycle integer NOT NULL DEFAULT 1 CHECK (retry_cycle >= 1),
    attempt_count integer NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
    next_attempt_at timestamptz,
    last_error_code text,
    last_error_message text,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    completed_at timestamptz,
    FOREIGN KEY (database_id, revision_id)
        REFERENCES log_service_database_revisions(database_id, id),
    UNIQUE (receipt_id, database_id),
    CHECK (status <> 'retry_waiting' OR next_attempt_at IS NOT NULL),
    CHECK ((status = 'succeeded') = (completed_at IS NOT NULL))
);

CREATE INDEX IF NOT EXISTS log_service_delivery_ready_idx
    ON log_service_deliveries(status, next_attempt_at, created_at, id)
    WHERE status IN ('queued', 'retry_waiting');

CREATE INDEX IF NOT EXISTS log_service_delivery_destination_idx
    ON log_service_deliveries(database_id, status, receipt_id);

CREATE TABLE IF NOT EXISTS log_service_delivery_attempts (
    id char(26) PRIMARY KEY,
    delivery_id char(26) NOT NULL REFERENCES log_service_deliveries(id),
    retry_cycle integer NOT NULL CHECK (retry_cycle >= 1),
    attempt_number integer NOT NULL CHECK (attempt_number >= 1),
    worker_id char(26) NOT NULL,
    outcome text NOT NULL DEFAULT 'running'
        CHECK (outcome IN ('running', 'succeeded', 'transient_error', 'permanent_error', 'interrupted')),
    started_at timestamptz NOT NULL DEFAULT now(),
    lease_expires_at timestamptz NOT NULL,
    finished_at timestamptz,
    error_code text,
    error_message text,
    UNIQUE (delivery_id, retry_cycle, attempt_number),
    CHECK (lease_expires_at > started_at),
    CHECK ((outcome = 'running') = (finished_at IS NULL))
);

CREATE UNIQUE INDEX IF NOT EXISTS log_service_one_running_attempt_idx
    ON log_service_delivery_attempts(delivery_id) WHERE outcome = 'running';

CREATE TABLE IF NOT EXISTS log_service_control (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    enabled boolean NOT NULL DEFAULT false,
    updated_at timestamptz NOT NULL DEFAULT now(),
    updated_by char(26)
);

INSERT INTO log_service_control(singleton) VALUES (true) ON CONFLICT (singleton) DO NOTHING;

CREATE TABLE IF NOT EXISTS log_service_worker_heartbeats (
    worker_id char(26) PRIMARY KEY,
    state text NOT NULL CHECK (state IN ('starting', 'installing', 'running', 'pausing', 'paused', 'degraded', 'stopping')),
    version text NOT NULL,
    started_at timestamptz NOT NULL,
    last_heartbeat_at timestamptz NOT NULL,
    last_error_code text,
    last_error_message text
);


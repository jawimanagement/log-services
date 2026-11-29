ALTER TABLE log_service_peer_applications ADD COLUMN IF NOT EXISTS attempt_count integer NOT NULL DEFAULT 0 CHECK(attempt_count>=0);
ALTER TABLE log_service_peer_applications ADD COLUMN IF NOT EXISTS claim_count integer NOT NULL DEFAULT 0 CHECK(claim_count>=0);
ALTER TABLE log_service_peer_applications ADD COLUMN IF NOT EXISTS max_attempts integer NOT NULL DEFAULT 3 CHECK(max_attempts>0);
ALTER TABLE log_service_peer_applications ADD COLUMN IF NOT EXISTS next_attempt_at timestamptz NOT NULL DEFAULT now();

ALTER TABLE log_service_peer_applications ADD COLUMN IF NOT EXISTS last_reconciled_at timestamptz NOT NULL DEFAULT '-infinity';

CREATE TABLE IF NOT EXISTS log_service_peer_application_attempts (
    id text PRIMARY KEY,
    origin_node_id text NOT NULL,
    group_id text NOT NULL,
    claim_number integer NOT NULL CHECK(claim_number>0),
    outcome text NOT NULL DEFAULT 'running' CHECK(outcome IN ('running','succeeded','waiting','conflict','permanent_error','transient_error','interrupted')),
    started_at timestamptz NOT NULL DEFAULT now(),
    lease_expires_at timestamptz NOT NULL,
    finished_at timestamptz,
    error_code text,
    FOREIGN KEY(origin_node_id,group_id) REFERENCES log_service_peer_applications(origin_node_id,group_id),
    UNIQUE(origin_node_id,group_id,claim_number),
    CHECK(lease_expires_at>started_at),
    CHECK((outcome='running')=(finished_at IS NULL))
);
CREATE UNIQUE INDEX IF NOT EXISTS log_service_peer_application_running_idx
    ON log_service_peer_application_attempts(origin_node_id,group_id) WHERE outcome='running';
CREATE INDEX IF NOT EXISTS log_service_peer_application_due_idx
    ON log_service_peer_applications(next_attempt_at) WHERE state IN ('received','waiting_predecessor');

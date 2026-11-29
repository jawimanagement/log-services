-- Complete-event subscriptions remain disabled until explicitly provisioned with a reviewed baseline.
ALTER TABLE log_service_peer_groups ADD COLUMN IF NOT EXISTS cloud_published boolean NOT NULL DEFAULT false;
ALTER TABLE log_service_peer_subscriptions ADD COLUMN IF NOT EXISTS scope_snapshot jsonb;
UPDATE log_service_peer_subscriptions SET scope_snapshot=scopes WHERE scope_snapshot IS NULL;
ALTER TABLE log_service_peer_subscriptions ADD COLUMN IF NOT EXISTS issued_position bigint NOT NULL DEFAULT 0
 CHECK(issued_position BETWEEN 0 AND 9007199254740991);

CREATE TABLE IF NOT EXISTS log_service_peer_pulls (
 id text PRIMARY KEY CHECK(id ~ '^[0-7][0-9A-HJKMNP-TV-Z]{25}$'),
 peer_node_id text NOT NULL REFERENCES log_service_peers(node_id),
 credential_revision_id text NOT NULL,
 inbound_grant_revision_id text NOT NULL REFERENCES log_service_peer_inbound_grants(id),
 endpoint_snapshot text NOT NULL CHECK(btrim(endpoint_snapshot)<>''),
 subscription_id text NOT NULL CHECK(subscription_id ~ '^[0-7][0-9A-HJKMNP-TV-Z]{25}$'),
 generation bigint NOT NULL CHECK(generation BETWEEN 1 AND 9007199254740991),
 scopes jsonb NOT NULL CHECK(jsonb_typeof(scopes)='array' AND jsonb_array_length(scopes)>0),
 config_snapshot jsonb NOT NULL,
 enabled boolean NOT NULL DEFAULT false,
 revoked_at timestamptz,
 snapshot_required boolean NOT NULL DEFAULT true,
 received_position bigint NOT NULL DEFAULT 0 CHECK(received_position BETWEEN 0 AND 9007199254740991),
 applied_position bigint NOT NULL DEFAULT 0 CHECK(applied_position>=0 AND applied_position<=received_position),
 acknowledged_received bigint NOT NULL DEFAULT 0 CHECK(acknowledged_received>=0 AND acknowledged_received<=received_position),
 acknowledged_applied bigint NOT NULL DEFAULT 0 CHECK(acknowledged_applied>=0 AND acknowledged_applied<=applied_position AND acknowledged_applied<=acknowledged_received),
 claim_id text,
 lease_expires_at timestamptz,
 claim_count integer NOT NULL DEFAULT 0 CHECK(claim_count>=0),
 attempt_count integer NOT NULL DEFAULT 0 CHECK(attempt_count>=0),
 max_attempts integer NOT NULL DEFAULT 3 CHECK(max_attempts>0),
 connection_waits integer NOT NULL DEFAULT 0 CHECK(connection_waits>=0),
 next_poll_at timestamptz NOT NULL DEFAULT now(),
 last_poll_at timestamptz,
 error_code text,
 needs_attention boolean NOT NULL DEFAULT false,
 created_at timestamptz NOT NULL DEFAULT now(),
 FOREIGN KEY(peer_node_id,credential_revision_id) REFERENCES log_service_peer_credentials(peer_node_id,id),
 UNIQUE(peer_node_id,subscription_id,generation),
 CHECK((claim_id IS NULL)=(lease_expires_at IS NULL)),
 CHECK(revoked_at IS NULL OR NOT enabled)
);
CREATE TABLE IF NOT EXISTS log_service_peer_pull_groups (
 pull_id text NOT NULL REFERENCES log_service_peer_pulls(id),
 position bigint NOT NULL CHECK(position BETWEEN 1 AND 9007199254740991),
 origin_node_id text NOT NULL,
 group_id text NOT NULL,
 digest text NOT NULL,
 PRIMARY KEY(pull_id,position),
 UNIQUE(pull_id,origin_node_id,group_id),
 FOREIGN KEY(origin_node_id,group_id,digest) REFERENCES log_service_peer_groups(origin_node_id,group_id,digest)
);
CREATE INDEX IF NOT EXISTS log_service_peer_pull_group_application_idx
 ON log_service_peer_pull_groups(origin_node_id,group_id,pull_id);
CREATE TABLE IF NOT EXISTS log_service_peer_pull_attempts (
 id text PRIMARY KEY,
 pull_id text NOT NULL REFERENCES log_service_peer_pulls(id),
 claim_number integer NOT NULL CHECK(claim_number>0),
 worker_id text NOT NULL,
 kind text NOT NULL CHECK(kind IN ('read','acknowledge')),
 outcome text NOT NULL DEFAULT 'running' CHECK(outcome IN ('running','succeeded','waiting','protocol_error','needs_attention','interrupted')),
 started_at timestamptz NOT NULL DEFAULT now(),
 lease_expires_at timestamptz NOT NULL,
 finished_at timestamptz,
 error_code text,
 UNIQUE(pull_id,claim_number),
 CHECK(lease_expires_at>started_at),
 CHECK((outcome='running')=(finished_at IS NULL))
);
CREATE UNIQUE INDEX IF NOT EXISTS log_service_peer_pull_one_claim_idx
 ON log_service_peer_pull_attempts(pull_id) WHERE outcome='running';
CREATE INDEX IF NOT EXISTS log_service_peer_pull_work_idx
 ON log_service_peer_pulls(next_poll_at) WHERE enabled AND NOT snapshot_required AND NOT needs_attention;
CREATE INDEX IF NOT EXISTS log_service_cloud_publication_idx
 ON log_service_peer_groups(received_at,origin_sequence) WHERE NOT cloud_published;

ALTER TABLE log_service_peer_groups ADD COLUMN IF NOT EXISTS accepted_pull_id text REFERENCES log_service_peer_pulls(id);

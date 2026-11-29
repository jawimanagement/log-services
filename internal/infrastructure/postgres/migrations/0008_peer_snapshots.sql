-- Snapshot transfer is opt-in. No business data is cleared or ownership assigned by this migration.
CREATE TABLE IF NOT EXISTS log_service_peer_snapshots (
 id text PRIMARY KEY,
 subscription_id text NOT NULL,
 generation bigint NOT NULL,
 peer_node_id text NOT NULL REFERENCES log_service_peers(node_id),
 scopes jsonb NOT NULL,
 state text NOT NULL DEFAULT 'requested' CHECK(state IN ('requested','building','ready','needs_attention','revoked')),
 manifest jsonb,
 replay_position bigint CHECK(replay_position>=0),
 claim_id text,
 lease_expires_at timestamptz,
 attempt_count integer NOT NULL DEFAULT 0 CHECK(attempt_count>=0),
 max_attempts integer NOT NULL DEFAULT 3 CHECK(max_attempts>0),
 error_code text,
 created_at timestamptz NOT NULL DEFAULT now(),
 expires_at timestamptz NOT NULL DEFAULT now()+interval '1 day',
 last_accessed_at timestamptz NOT NULL DEFAULT now(),
 installed_at timestamptz,
 FOREIGN KEY(subscription_id,generation) REFERENCES log_service_peer_subscriptions(id,generation),
 CHECK((claim_id IS NULL)=(lease_expires_at IS NULL)),
 CHECK((state='ready')=(manifest IS NOT NULL))
);
CREATE TABLE IF NOT EXISTS log_service_peer_snapshot_pages (
 snapshot_id text NOT NULL REFERENCES log_service_peer_snapshots(id),
 page_index integer NOT NULL CHECK(page_index>=0 AND page_index<128),
 digest text NOT NULL,
 content bytea NOT NULL CHECK(octet_length(content)<=1048576),
 PRIMARY KEY(snapshot_id,page_index)
);
CREATE TABLE IF NOT EXISTS log_service_peer_snapshot_installs (
 id text PRIMARY KEY,
 pull_id text NOT NULL REFERENCES log_service_peer_pulls(id),
 scopes jsonb NOT NULL,
 state text NOT NULL DEFAULT 'requesting' CHECK(state IN ('requesting','waiting','downloading','applying','acknowledging','complete','needs_attention')),
 manifest jsonb,
 downloaded_pages integer NOT NULL DEFAULT 0 CHECK(downloaded_pages>=0 AND downloaded_pages<=128),
 downloaded_bytes bigint NOT NULL DEFAULT 0 CHECK(downloaded_bytes>=0 AND downloaded_bytes<=67108864),
 claim_id text,
 lease_expires_at timestamptz,
 attempt_count integer NOT NULL DEFAULT 0 CHECK(attempt_count>=0),
 max_attempts integer NOT NULL DEFAULT 3 CHECK(max_attempts>0),
 connection_waits integer NOT NULL DEFAULT 0 CHECK(connection_waits>=0),
 next_attempt_at timestamptz NOT NULL DEFAULT now(),
 error_code text,
 created_at timestamptz NOT NULL DEFAULT now(),
 completed_at timestamptz,
 CHECK((claim_id IS NULL)=(lease_expires_at IS NULL))
);
CREATE UNIQUE INDEX IF NOT EXISTS log_service_peer_snapshot_one_install_idx
 ON log_service_peer_snapshot_installs(pull_id) WHERE state NOT IN ('complete','needs_attention');
CREATE TABLE IF NOT EXISTS log_service_peer_snapshot_downloads (
 install_id text NOT NULL REFERENCES log_service_peer_snapshot_installs(id),
 page_index integer NOT NULL CHECK(page_index>=0 AND page_index<128),
 digest text NOT NULL,
 content bytea NOT NULL CHECK(octet_length(content)<=1048576),
 PRIMARY KEY(install_id,page_index)
);
ALTER TABLE log_service_peer_pulls ADD COLUMN IF NOT EXISTS baseline_position bigint NOT NULL DEFAULT 0 CHECK(baseline_position>=0 AND baseline_position<=received_position);
ALTER TABLE log_service_peer_subscriptions ADD COLUMN IF NOT EXISTS support_until timestamptz;
CREATE TABLE IF NOT EXISTS log_service_peer_retention (
 singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
 enabled boolean NOT NULL DEFAULT false,
 minimum_age_days integer NOT NULL DEFAULT 30 CHECK(minimum_age_days>=1),
 batch_size integer NOT NULL DEFAULT 500 CHECK(batch_size BETWEEN 1 AND 5000),
 last_run_at timestamptz,
 last_pruned_count integer NOT NULL DEFAULT 0 CHECK(last_pruned_count>=0)
);
INSERT INTO log_service_peer_retention(singleton) VALUES(true) ON CONFLICT DO NOTHING;
CREATE INDEX IF NOT EXISTS log_service_peer_snapshot_build_idx ON log_service_peer_snapshots(created_at) WHERE state IN ('requested','building');
CREATE INDEX IF NOT EXISTS log_service_peer_snapshot_install_idx ON log_service_peer_snapshot_installs(next_attempt_at) WHERE state NOT IN ('complete','needs_attention');
CREATE INDEX IF NOT EXISTS log_service_peer_snapshot_recent_idx ON log_service_peer_snapshots(created_at DESC,id);
CREATE INDEX IF NOT EXISTS log_service_peer_install_recent_idx ON log_service_peer_snapshot_installs(created_at DESC,id);
-- Identity/digest ledgers, ownership tombstones and source receipts remain retained indefinitely.
ALTER TABLE log_service_peer_groups ALTER COLUMN canonical_content DROP NOT NULL;
ALTER TABLE log_service_peer_groups ADD COLUMN IF NOT EXISTS payload_retired_at timestamptz;
DO $migration$ BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_constraint WHERE conrelid='log_service_peer_groups'::regclass AND conname='log_service_peer_payload_retirement_check') THEN
  ALTER TABLE log_service_peer_groups ADD CONSTRAINT log_service_peer_payload_retirement_check CHECK((canonical_content IS NULL)=(payload_retired_at IS NOT NULL));
 END IF;
END $migration$;

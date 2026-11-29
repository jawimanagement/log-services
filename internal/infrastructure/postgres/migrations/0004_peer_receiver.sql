-- Incoming credentials are independent of outbound encrypted connection secrets.
-- Store only SHA-256 of a uniformly random 32-byte token; show the token once at provisioning.
CREATE TABLE IF NOT EXISTS log_service_peer_inbound_credentials (
    id text PRIMARY KEY CHECK(id ~ '^[0-7][0-9A-HJKMNP-TV-Z]{25}$'),
    peer_node_id text NOT NULL REFERENCES log_service_peers(node_id),
    token_hash bytea NOT NULL CHECK(octet_length(token_hash)=32),
    created_at timestamptz NOT NULL DEFAULT now(),
    expires_at timestamptz,
    revoked_at timestamptz,
    CHECK(expires_at IS NULL OR expires_at>created_at)
);
CREATE INDEX IF NOT EXISTS log_service_peer_inbound_credential_node_idx
    ON log_service_peer_inbound_credentials(peer_node_id);

-- A central/cloud relay may preserve origins only from this explicit delegation list.
-- New grants default to disabled; credential rotation does not silently widen privileges.
CREATE TABLE IF NOT EXISTS log_service_peer_inbound_grants (
    id text PRIMARY KEY,
    peer_node_id text NOT NULL REFERENCES log_service_peers(node_id),
    revision_number integer NOT NULL CHECK(revision_number>0),
    scopes jsonb NOT NULL CHECK(jsonb_typeof(scopes)='array' AND jsonb_array_length(scopes)>0),
    origin_node_ids text[] NOT NULL CHECK(cardinality(origin_node_ids)>0 AND array_position(origin_node_ids,NULL) IS NULL),
    enabled boolean NOT NULL DEFAULT false,
    created_at timestamptz NOT NULL DEFAULT now(),
    revoked_at timestamptz,
    UNIQUE(peer_node_id,revision_number),
    CHECK(revoked_at IS NULL OR NOT enabled)
);
CREATE UNIQUE INDEX IF NOT EXISTS log_service_peer_inbound_active_grant_idx
    ON log_service_peer_inbound_grants(peer_node_id) WHERE enabled;

-- Preserve the first acceptance's authorization provenance; local groups keep both NULL.
ALTER TABLE log_service_peer_groups ADD COLUMN IF NOT EXISTS accepted_credential_revision_id text
    REFERENCES log_service_peer_inbound_credentials(id);
ALTER TABLE log_service_peer_groups ADD COLUMN IF NOT EXISTS accepted_grant_revision_id text
    REFERENCES log_service_peer_inbound_grants(id);
DO $migration$
BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_constraint WHERE conrelid='log_service_peer_groups'::regclass AND conname='log_service_peer_acceptance_provenance_check') THEN
  ALTER TABLE log_service_peer_groups ADD CONSTRAINT log_service_peer_acceptance_provenance_check
   CHECK((accepted_credential_revision_id IS NULL)=(accepted_grant_revision_id IS NULL));
 END IF;
END
$migration$;

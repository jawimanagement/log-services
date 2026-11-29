-- Operator configuration is additive and inert: no source guards, routes, grants or subscriptions are enabled.
CREATE TABLE IF NOT EXISTS log_service_peer_node_config (
 singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
 node_id text NOT NULL UNIQUE REFERENCES log_service_peer_nodes(id),
 revision_id text NOT NULL,
 updated_by text NOT NULL,
 updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS log_service_peer_config_revisions (
 id text PRIMARY KEY,
 peer_node_id text NOT NULL REFERENCES log_service_peers(node_id),
 credential_revision_id text REFERENCES log_service_peer_credentials(id),
 endpoint text NOT NULL,
 event_ids text[] NOT NULL CHECK(cardinality(event_ids) BETWEEN 1 AND 128),
 origin_node_ids text[] NOT NULL CHECK(cardinality(origin_node_ids) BETWEEN 1 AND 256),
 created_by text NOT NULL,
 created_at timestamptz NOT NULL DEFAULT now(),
 tested_at timestamptz,
 test_code text,
 identity_verified boolean NOT NULL DEFAULT false
);
ALTER TABLE log_service_peers ADD COLUMN IF NOT EXISTS config_revision_id text REFERENCES log_service_peer_config_revisions(id);
CREATE TABLE IF NOT EXISTS log_service_peer_config_audit (
 id text PRIMARY KEY,
 actor_id text NOT NULL,
 action text NOT NULL,
 reference_id text NOT NULL,
 created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS log_service_peer_config_recent_idx ON log_service_peer_config_revisions(peer_node_id,created_at DESC);
CREATE INDEX IF NOT EXISTS log_service_peer_config_audit_recent_idx ON log_service_peer_config_audit(created_at DESC,id);

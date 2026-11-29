-- Additive peer storage. No node, peer, subscription or worker is enabled here.
CREATE TABLE IF NOT EXISTS log_service_peer_nodes (
    id text PRIMARY KEY CHECK (id ~ '^[0-7][0-9A-HJKMNP-TV-Z]{25}$'),
    name text NOT NULL CHECK (btrim(name) <> ''),
    capabilities text[] NOT NULL CHECK (cardinality(capabilities) BETWEEN 1 AND 3
        AND capabilities <@ ARRAY['arena','centralized','cloud']::text[]
        AND array_position(capabilities, NULL) IS NULL),
    is_local boolean NOT NULL DEFAULT false,
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE UNIQUE INDEX IF NOT EXISTS log_service_one_local_peer_node_idx
    ON log_service_peer_nodes(is_local) WHERE is_local;

CREATE TABLE IF NOT EXISTS log_service_peers (
    node_id text PRIMARY KEY REFERENCES log_service_peer_nodes(id),
    endpoint text NOT NULL CHECK (btrim(endpoint) <> ''),
    enabled boolean NOT NULL DEFAULT false,
    revoked_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT now(),
    CHECK (revoked_at IS NULL OR NOT enabled)
);
CREATE TABLE IF NOT EXISTS log_service_peer_credentials (
    id text PRIMARY KEY,
    peer_node_id text NOT NULL REFERENCES log_service_peers(node_id),
    secret_ciphertext bytea NOT NULL CHECK (octet_length(secret_ciphertext) > 0),
    created_at timestamptz NOT NULL DEFAULT now(),
    revoked_at timestamptz,
    UNIQUE(peer_node_id,id)
);
CREATE TABLE IF NOT EXISTS log_service_peer_routes (
    id text PRIMARY KEY,
    peer_node_id text NOT NULL REFERENCES log_service_peers(node_id),
    revision_number integer NOT NULL CHECK (revision_number > 0),
    scopes jsonb NOT NULL CHECK (jsonb_typeof(scopes) = 'array' AND jsonb_array_length(scopes) > 0),
    credential_revision_id text NOT NULL,
    max_attempts integer NOT NULL DEFAULT 3 CHECK (max_attempts > 0),
    enabled boolean NOT NULL DEFAULT false,
    revoked_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT now(),
    FOREIGN KEY(peer_node_id,credential_revision_id) REFERENCES log_service_peer_credentials(peer_node_id,id),
    UNIQUE(peer_node_id,revision_number), UNIQUE(peer_node_id,id),
    CHECK (revoked_at IS NULL OR NOT enabled)
);
CREATE UNIQUE INDEX IF NOT EXISTS log_service_current_peer_route_idx
    ON log_service_peer_routes(peer_node_id) WHERE enabled;

-- Origin is deliberately not a peer FK: forwarded origins need not be direct connections.
-- canonical_content retains exact normalized bytes; JSONB alone loses numeric spelling.
CREATE TABLE IF NOT EXISTS log_service_peer_groups (
    origin_node_id text NOT NULL CHECK (origin_node_id ~ '^[0-7][0-9A-HJKMNP-TV-Z]{25}$'),
    group_id text NOT NULL CHECK (group_id ~ '^[0-7][0-9A-HJKMNP-TV-Z]{25}$'),
    event_id text NOT NULL CHECK (event_id ~ '^[0-7][0-9A-HJKMNP-TV-Z]{25}$'),
    origin_transaction_id text NOT NULL CHECK (length(origin_transaction_id) BETWEEN 1 AND 128),
    origin_sequence bigint NOT NULL CHECK (origin_sequence BETWEEN 1 AND 9007199254740991),
    protocol_version integer NOT NULL CHECK (protocol_version = 1),
    payload_version integer NOT NULL CHECK (payload_version = 1),
    digest text NOT NULL CHECK (digest ~ '^[0-9a-f]{64}$'),
    canonical_content bytea NOT NULL CHECK (octet_length(canonical_content) BETWEEN 1 AND 1048576),
    received_from_node_id text NOT NULL REFERENCES log_service_peer_nodes(id),
    received_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY(origin_node_id,group_id),
    UNIQUE(origin_node_id,event_id,origin_sequence),
    UNIQUE(origin_node_id,event_id,origin_transaction_id),
    UNIQUE(origin_node_id,group_id,digest)
);
CREATE TABLE IF NOT EXISTS log_service_peer_applications (
    origin_node_id text NOT NULL,
    group_id text NOT NULL,
    state text NOT NULL DEFAULT 'received' CHECK (state IN
        ('received','applying','waiting_predecessor','applied','conflict','needs_attention')),
    claim_id text,
    lease_expires_at timestamptz,
    error_code text,
    applied_at timestamptz,
    PRIMARY KEY(origin_node_id,group_id),
    FOREIGN KEY(origin_node_id,group_id) REFERENCES log_service_peer_groups(origin_node_id,group_id),
    CHECK ((state = 'applied') = (applied_at IS NOT NULL)),
    CHECK ((state = 'applying') = (claim_id IS NOT NULL AND lease_expires_at IS NOT NULL)),
    CHECK (state = 'applying' OR (claim_id IS NULL AND lease_expires_at IS NULL))
);
CREATE INDEX IF NOT EXISTS log_service_peer_application_work_idx
    ON log_service_peer_applications(state,lease_expires_at) WHERE state <> 'applied';

CREATE TABLE IF NOT EXISTS log_service_peer_forwarding (
    id text PRIMARY KEY,
    origin_node_id text NOT NULL,
    group_id text NOT NULL,
    peer_node_id text NOT NULL,
    route_revision_id text NOT NULL,
    state text NOT NULL DEFAULT 'blocked_application' CHECK (state IN
        ('blocked_application','queued','sending','retry_waiting','delivered','needs_attention','revoked')),
    retry_cycle integer NOT NULL DEFAULT 1 CHECK (retry_cycle > 0),
    attempt_count integer NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
    next_attempt_at timestamptz,
    delivered_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT now(),
    FOREIGN KEY(origin_node_id,group_id) REFERENCES log_service_peer_groups(origin_node_id,group_id),
    FOREIGN KEY(peer_node_id,route_revision_id) REFERENCES log_service_peer_routes(peer_node_id,id),
    UNIQUE(origin_node_id,group_id,peer_node_id),
    CHECK ((state = 'delivered') = (delivered_at IS NOT NULL)),
    CHECK (state <> 'retry_waiting' OR next_attempt_at IS NOT NULL)
);
CREATE INDEX IF NOT EXISTS log_service_peer_forwarding_work_idx
    ON log_service_peer_forwarding(peer_node_id,state,next_attempt_at,created_at);
CREATE TABLE IF NOT EXISTS log_service_peer_attempts (
    id text PRIMARY KEY,
    forwarding_id text NOT NULL REFERENCES log_service_peer_forwarding(id),
    retry_cycle integer NOT NULL CHECK (retry_cycle > 0),
    attempt_number integer NOT NULL CHECK (attempt_number > 0),
    worker_id text NOT NULL,
    outcome text NOT NULL DEFAULT 'running' CHECK (outcome IN
        ('running','accepted','transient_error','permanent_error','interrupted')),
    started_at timestamptz NOT NULL DEFAULT now(),
    lease_expires_at timestamptz NOT NULL,
    finished_at timestamptz,
    error_code text,
    UNIQUE(forwarding_id,retry_cycle,attempt_number),
    CHECK (lease_expires_at > started_at),
    CHECK ((outcome = 'running') = (finished_at IS NULL))
);
CREATE UNIQUE INDEX IF NOT EXISTS log_service_peer_one_running_attempt_idx
    ON log_service_peer_attempts(forwarding_id) WHERE outcome = 'running';

-- Each scope generation has its own cursor namespace. New scope => new generation.
CREATE TABLE IF NOT EXISTS log_service_peer_subscriptions (
    id text NOT NULL,
    generation bigint NOT NULL CHECK (generation BETWEEN 1 AND 9007199254740991),
    peer_node_id text NOT NULL REFERENCES log_service_peers(node_id),
    scopes jsonb NOT NULL CHECK (jsonb_typeof(scopes) = 'array' AND jsonb_array_length(scopes) > 0),
    enabled boolean NOT NULL DEFAULT false,
    revoked_at timestamptz,
    next_position bigint NOT NULL DEFAULT 1 CHECK (next_position BETWEEN 1 AND 9007199254740991),
    retained_from bigint NOT NULL DEFAULT 1 CHECK (retained_from > 0 AND retained_from <= next_position),
    PRIMARY KEY(id,generation),
    CHECK (revoked_at IS NULL OR NOT enabled)
);
CREATE UNIQUE INDEX IF NOT EXISTS log_service_peer_active_subscription_idx
    ON log_service_peer_subscriptions(id) WHERE enabled;
-- Allocate feed positions by UPDATE ... RETURNING on the subscription row in the
-- SAME transaction as insertion. Never use a sequence/identity as a commit cursor.
CREATE TABLE IF NOT EXISTS log_service_peer_feed (
    subscription_id text NOT NULL,
    generation bigint NOT NULL,
    position bigint NOT NULL CHECK (position BETWEEN 1 AND 9007199254740991),
    origin_node_id text NOT NULL,
    group_id text NOT NULL,
    PRIMARY KEY(subscription_id,generation,position),
    FOREIGN KEY(subscription_id,generation) REFERENCES log_service_peer_subscriptions(id,generation),
    FOREIGN KEY(origin_node_id,group_id) REFERENCES log_service_peer_groups(origin_node_id,group_id),
    UNIQUE(subscription_id,generation,origin_node_id,group_id)
);
CREATE TABLE IF NOT EXISTS log_service_peer_progress (
    subscription_id text NOT NULL,
    generation bigint NOT NULL,
    received_position bigint NOT NULL DEFAULT 0 CHECK (received_position >= 0 AND received_position <= 9007199254740991),
    applied_position bigint NOT NULL DEFAULT 0 CHECK (applied_position >= 0 AND applied_position <= received_position),
    snapshot_required boolean NOT NULL DEFAULT true,
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY(subscription_id,generation),
    FOREIGN KEY(subscription_id,generation) REFERENCES log_service_peer_subscriptions(id,generation)
);

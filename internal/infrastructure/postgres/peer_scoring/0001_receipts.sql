-- Service-owned infrastructure colocated with scoring. Never routes as business data.
CREATE TABLE IF NOT EXISTS log_service_peer_apply_receipts (
    origin_node_id text NOT NULL CHECK (origin_node_id ~ '^[0-7][0-9A-HJKMNP-TV-Z]{25}$'),
    group_id text NOT NULL CHECK (group_id ~ '^[0-7][0-9A-HJKMNP-TV-Z]{25}$'),
    digest text NOT NULL CHECK (digest ~ '^[0-9a-f]{64}$'),
    event_id text NOT NULL,
    origin_sequence bigint NOT NULL CHECK (origin_sequence BETWEEN 1 AND 9007199254740991),
    applied_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY(origin_node_id,group_id),
    UNIQUE(origin_node_id,event_id,origin_sequence)
);
CREATE TABLE IF NOT EXISTS log_service_peer_ownership (
    event_id text NOT NULL,
    entity_kind text NOT NULL,
    entity_id text NOT NULL,
    ownership_scope text NOT NULL CHECK (ownership_scope IN ('planning','execution')),
    arena integer NOT NULL CHECK (arena >= 0),
    owner_node_id text NOT NULL,
    authority_epoch bigint NOT NULL CHECK (authority_epoch BETWEEN 1 AND 9007199254740991),
    record_version bigint NOT NULL CHECK (record_version BETWEEN 0 AND 9007199254740991),
    deleted boolean NOT NULL DEFAULT false,
    PRIMARY KEY(event_id,entity_kind,entity_id,ownership_scope),
    CHECK (ownership_scope <> 'execution' OR arena > 0)
);
-- Updated in the same transaction as effects and receipts; device clocks are irrelevant.
CREATE TABLE IF NOT EXISTS log_service_peer_streams (
    origin_node_id text NOT NULL,
    event_id text NOT NULL,
    applied_sequence bigint NOT NULL CHECK (applied_sequence BETWEEN 0 AND 9007199254740991),
    PRIMARY KEY(origin_node_id,event_id)
);

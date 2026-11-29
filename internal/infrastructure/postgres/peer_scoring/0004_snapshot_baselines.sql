CREATE TABLE log_service_peer_snapshot_receipts (
 snapshot_id text PRIMARY KEY, digest text NOT NULL, subscription_id text NOT NULL,
 generation bigint NOT NULL, feed_position bigint NOT NULL, target_node_id text NOT NULL,
 source_node_id text NOT NULL, applied_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE log_service_peer_snapshot_permits (
 source_transaction text NOT NULL, entity_kind text NOT NULL, entity_id text NOT NULL,
 event_id text NOT NULL, arena integer NOT NULL, operation text NOT NULL CHECK(operation IN ('patch','delete')),
 fields jsonb NOT NULL, field_scopes jsonb NOT NULL, ownership jsonb NOT NULL,
 PRIMARY KEY(source_transaction,entity_kind,entity_id)
);
ALTER FUNCTION log_service_peer_consume_permit(text,text,jsonb,jsonb) RENAME TO log_service_peer_consume_change_permit;
CREATE FUNCTION log_service_peer_consume_permit(kind text,operation text,before_value jsonb,after_value jsonb) RETURNS boolean LANGUAGE plpgsql AS $$
DECLARE permit record; context record; item record; own record; expected jsonb; scope text; delta jsonb; record_id text;
BEGIN
 record_id:=coalesce(after_value->>'id',before_value->>'id');
 DELETE FROM log_service_peer_snapshot_permits WHERE source_transaction=pg_current_xact_id()::text AND entity_kind=kind AND entity_id=record_id RETURNING * INTO permit;
 IF NOT FOUND THEN RETURN log_service_peer_consume_change_permit(kind,operation,before_value,after_value); END IF;
 SELECT * INTO context FROM log_service_peer_apply_context WHERE source_transaction=permit.source_transaction AND mode='apply';
 IF NOT FOUND OR NOT EXISTS(SELECT 1 FROM log_service_peer_local_control WHERE singleton AND enabled) THEN RAISE EXCEPTION 'Snapshot application disabled' USING ERRCODE='42501'; END IF;
 IF NOT EXISTS(SELECT 1 FROM log_service_peer_bindings WHERE entity_kind=kind AND entity_id=record_id AND event_id=permit.event_id AND arena=permit.arena) THEN RAISE EXCEPTION 'Snapshot binding mismatch' USING ERRCODE='42501'; END IF;
 IF operation='UPDATE' AND before_value->>'id' IS DISTINCT FROM after_value->>'id' THEN RAISE EXCEPTION 'Snapshot identity mismatch' USING ERRCODE='42501'; END IF;
 IF (operation='DELETE')<>(permit.operation='delete') THEN RAISE EXCEPTION 'Snapshot operation mismatch' USING ERRCODE='42501'; END IF;
 SELECT coalesce(jsonb_object_agg(key,value),'{}') INTO delta FROM jsonb_each(coalesce(after_value,'{}')-'id') WHERE NOT(coalesce(before_value,'{}') ? key) OR before_value->key IS DISTINCT FROM value;
 FOR item IN SELECT * FROM jsonb_each(delta) LOOP
  IF NOT(permit.fields ? item.key) OR permit.fields->item.key IS DISTINCT FROM item.value THEN RAISE EXCEPTION 'Snapshot field exceeds permit' USING ERRCODE='42501'; END IF;
  scope:=permit.field_scopes->>item.key;
  IF scope IS NULL OR NOT EXISTS(SELECT 1 FROM log_service_peer_field_policy WHERE entity_kind=kind AND field_name=item.key AND ownership_scope IN (scope,'intent')) THEN RAISE EXCEPTION 'Snapshot field scope denied' USING ERRCODE='42501'; END IF;
 END LOOP;
 FOR scope,expected IN SELECT * FROM jsonb_each(permit.ownership) LOOP
  SELECT * INTO own FROM log_service_peer_ownership WHERE event_id=permit.event_id AND entity_kind=kind AND entity_id=record_id AND ownership_scope=scope FOR UPDATE;
  IF NOT FOUND OR own.owner_node_id<>expected->>'node_id' OR own.authority_epoch<>(expected->>'epoch')::bigint OR own.record_version<>(expected->>'version')::bigint OR own.deleted<>(expected->>'deleted')::boolean THEN RAISE EXCEPTION 'Snapshot ownership fence mismatch' USING ERRCODE='42501'; END IF;
 END LOOP;
 RETURN true;
END $$;

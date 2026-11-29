-- These are worker-owned provenance/permits, not business entities or new originating events.
CREATE TABLE log_service_peer_apply_context (
 source_transaction text PRIMARY KEY,
 origin_node_id text NOT NULL, group_id text NOT NULL, event_id text NOT NULL,
 digest text, mode text NOT NULL CHECK(mode IN ('apply','projection')),
 created_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE log_service_peer_apply_permits (
 source_transaction text NOT NULL REFERENCES log_service_peer_apply_context(source_transaction),
 entity_kind text NOT NULL, entity_id text NOT NULL,
 operation text NOT NULL CHECK(operation IN ('patch','delete')),
 effect_kind text NOT NULL CHECK(effect_kind IN ('root','projection')),
 fields jsonb NOT NULL, field_scopes jsonb NOT NULL, versions jsonb NOT NULL,
 PRIMARY KEY(source_transaction,entity_kind,entity_id)
);
CREATE TABLE log_service_peer_effects (
 origin_node_id text NOT NULL, group_id text NOT NULL,
 entity_kind text NOT NULL, entity_id text NOT NULL, effect_key text NOT NULL,
 before_row jsonb, after_row jsonb, audit_id text NOT NULL,
 created_at timestamptz NOT NULL DEFAULT now(),
 PRIMARY KEY(origin_node_id,group_id,entity_kind,entity_id,effect_key)
);

-- Audit redaction follows the existing backend rule; authoritative business values remain unchanged.
CREATE FUNCTION log_service_peer_redact(value jsonb) RETURNS jsonb LANGUAGE plpgsql AS $$
DECLARE result jsonb;
BEGIN
 IF jsonb_typeof(value)='object' THEN
  SELECT coalesce(jsonb_object_agg(key,CASE WHEN key ~* 'password|token|secret|cookie|authorization' THEN '"[REDACTED]"'::jsonb ELSE log_service_peer_redact(v) END),'{}') INTO result FROM jsonb_each(value) e(key,v);
  RETURN result;
 ELSIF jsonb_typeof(value)='array' THEN
  SELECT coalesce(jsonb_agg(log_service_peer_redact(v) ORDER BY position),'[]') INTO result FROM jsonb_array_elements(value) WITH ORDINALITY e(v,position);
  RETURN result;
 END IF;
 RETURN value;
END $$;

-- Every replicated/derived physical effect gets local audit provenance but no new peer-origin facts.
CREATE FUNCTION log_service_peer_audit(kind text,record_id text,operation text,before_value jsonb,after_value jsonb,effect text) RETURNS void LANGUAGE plpgsql AS $$
DECLARE context record; header record; audit_id text:=log_service_peer_random_id(); payload jsonb;
BEGIN
 SELECT * INTO context FROM log_service_peer_apply_context WHERE source_transaction=pg_current_xact_id()::text;
 IF NOT FOUND THEN RAISE EXCEPTION 'Missing peer effect provenance' USING ERRCODE='42501'; END IF;
 payload:=jsonb_build_object('id',audit_id,'operation',operation,'status','success','message',null,
  'data',log_service_peer_redact(jsonb_build_object('action','peer_'||effect,'origin_node_id',context.origin_node_id,'group_id',context.group_id,'digest',context.digest,'before',before_value,'after',after_value)),
  'reference_table',kind,'reference_column','id','reference_value',record_id,'created_at',extract(epoch FROM clock_timestamp())*1000,'increment',1,'processed',false);
 INSERT INTO logs SELECT (jsonb_populate_record(NULL::logs,payload)).*;
 INSERT INTO log_service_peer_effects(origin_node_id,group_id,entity_kind,entity_id,effect_key,before_row,after_row,audit_id)
 VALUES(context.origin_node_id,context.group_id,kind,record_id,effect,log_service_peer_redact(before_value),log_service_peer_redact(after_value),audit_id)
 ON CONFLICT(origin_node_id,group_id,entity_kind,entity_id,effect_key) DO UPDATE SET after_row=EXCLUDED.after_row,audit_id=EXCLUDED.audit_id;
END $$;

-- A corner with a feeder is a projection of that feeder's persisted winner, including NULL corrections.
CREATE FUNCTION log_service_peer_corner_value(target_id text,corner text,target_value jsonb DEFAULT NULL) RETURNS jsonb LANGUAGE plpgsql AS $$
DECLARE feeder record; target jsonb; count integer;
BEGIN
 IF corner NOT IN ('red','blue') THEN RAISE EXCEPTION 'Invalid bracket corner' USING ERRCODE='42501'; END IF;
 SELECT coalesce(target_value,to_jsonb(m)) INTO target FROM match_schedule m WHERE id::text=target_id;
 IF target IS NULL THEN target:=target_value; END IF;
 IF target IS NULL THEN RAISE EXCEPTION 'Bracket target missing' USING ERRCODE='23503'; END IF;
 SELECT count(*) INTO count FROM match_schedule WHERE next_match_schedule_id::text=target_id AND next_corner::text=corner;
 IF count>1 THEN RAISE EXCEPTION 'Ambiguous bracket feeder' USING ERRCODE='42501'; END IF;
 IF count=0 THEN RETURN 'null'::jsonb; END IF;
 SELECT * INTO feeder FROM match_schedule WHERE next_match_schedule_id::text=target_id AND next_corner::text=corner;
 IF feeder.id::text=target->>'id' OR feeder.events_id::text<>target->>'events_id' OR feeder.weight_id::text<>target->>'weight_id' OR feeder.pool<>(target->>'pool')::integer OR feeder.schedule_type::text<>target->>'schedule_type' THEN
  RAISE EXCEPTION 'Invalid cross-bracket progression' USING ERRCODE='42501';
 END IF;
 IF feeder.winner IS NOT NULL AND feeder.winner IS DISTINCT FROM feeder.red_corner AND feeder.winner IS DISTINCT FROM feeder.blue_corner THEN
  RAISE EXCEPTION 'Winner is not a feeder team' USING ERRCODE='42501';
 END IF;
 RETURN coalesce(to_jsonb(feeder.winner),'null');
END $$;

-- Shared corner patches may initialize a projection, but cannot contradict a feeder's result.
CREATE FUNCTION log_service_peer_guard_corner(kind text,operation text,before_value jsonb,after_value jsonb) RETURNS void LANGUAGE plpgsql AS $$
DECLARE corner text; key text; expected jsonb; record_id text;
BEGIN
 IF kind<>'match_schedule' OR operation='DELETE' OR NOT EXISTS(SELECT 1 FROM log_service_peer_local_control WHERE singleton AND enabled) THEN RETURN; END IF;
 record_id:=after_value->>'id';
 FOREACH corner IN ARRAY ARRAY['red','blue'] LOOP
  key:=corner||'_corner';
  IF NOT(after_value ? key) OR (before_value ? key AND before_value->key IS NOT DISTINCT FROM after_value->key) THEN CONTINUE; END IF;
  IF EXISTS(SELECT 1 FROM match_schedule WHERE next_match_schedule_id::text=record_id AND next_corner::text=corner) THEN
   expected:=log_service_peer_corner_value(record_id,corner,after_value);
   IF after_value->key IS DISTINCT FROM expected THEN RAISE EXCEPTION 'Derived bracket corner cannot be overwritten' USING ERRCODE='42501'; END IF;
  END IF;
 END LOOP;
END $$;

-- Only a one-write permit with exact values bypasses local-origin capture; no session flag disables guards.
CREATE FUNCTION log_service_peer_consume_permit(kind text,operation text,before_value jsonb,after_value jsonb) RETURNS boolean LANGUAGE plpgsql AS $$
DECLARE permit record; context record; own record; delta jsonb; item record; scope text; version jsonb; record_id text;
BEGIN
 record_id:=coalesce(after_value->>'id',before_value->>'id');
 DELETE FROM log_service_peer_apply_permits WHERE source_transaction=pg_current_xact_id()::text AND entity_kind=kind AND entity_id=record_id RETURNING * INTO permit;
 IF NOT FOUND THEN RETURN false; END IF;
 IF NOT EXISTS(SELECT 1 FROM log_service_peer_local_control WHERE singleton AND enabled) THEN RAISE EXCEPTION 'Peer application mode disabled' USING ERRCODE='42501'; END IF;
 SELECT * INTO context FROM log_service_peer_apply_context WHERE source_transaction=permit.source_transaction;
 IF operation='UPDATE' AND before_value->>'id' IS DISTINCT FROM after_value->>'id' THEN RAISE EXCEPTION 'Peer identity is immutable' USING ERRCODE='42501'; END IF;
 IF (operation='DELETE')<>(permit.operation='delete') THEN RAISE EXCEPTION 'Peer operation permit mismatch' USING ERRCODE='42501'; END IF;
 SELECT coalesce(jsonb_object_agg(key,value),'{}') INTO delta FROM jsonb_each(coalesce(after_value,'{}')-'id') WHERE NOT(coalesce(before_value,'{}') ? key) OR before_value->key IS DISTINCT FROM value;
 FOR item IN SELECT * FROM jsonb_each(delta) LOOP
  IF NOT(permit.fields ? item.key) OR permit.fields->item.key IS DISTINCT FROM item.value THEN RAISE EXCEPTION 'Peer write exceeds exact field permit' USING ERRCODE='42501'; END IF;
 END LOOP;
 IF permit.effect_kind='projection' THEN
  IF kind<>'match_schedule' OR (SELECT count(*) FROM jsonb_object_keys(permit.fields))<>1 THEN RAISE EXCEPTION 'Invalid projection permit' USING ERRCODE='42501'; END IF;
  FOR item IN SELECT * FROM jsonb_each(permit.fields) LOOP
   IF item.key NOT IN ('red_corner','blue_corner') OR item.value IS DISTINCT FROM log_service_peer_corner_value(record_id,split_part(item.key,'_',1)) THEN RAISE EXCEPTION 'Invalid projected value' USING ERRCODE='42501'; END IF;
  END LOOP;
 ELSE
  FOR scope,version IN SELECT * FROM jsonb_each(permit.versions) LOOP
   SELECT * INTO own FROM log_service_peer_ownership WHERE event_id=context.event_id AND entity_kind=kind AND entity_id=record_id AND ownership_scope=scope FOR UPDATE;
   IF NOT FOUND OR own.owner_node_id<>context.origin_node_id OR own.authority_epoch<>(version->>'epoch')::bigint OR own.record_version<>(version->>'expected')::bigint OR own.deleted THEN RAISE EXCEPTION 'Peer ownership permit stale' USING ERRCODE='42501'; END IF;
  END LOOP;
  FOR item IN SELECT * FROM jsonb_each(delta) LOOP
   scope:=permit.field_scopes->>item.key;
   IF scope IS NULL OR NOT EXISTS(SELECT 1 FROM log_service_peer_field_policy WHERE entity_kind=kind AND field_name=item.key AND ownership_scope IN (scope,'intent')) THEN RAISE EXCEPTION 'Peer field scope not allowed' USING ERRCODE='42501'; END IF;
  END LOOP;
  PERFORM log_service_peer_guard_corner(kind,operation,before_value,after_value);
 END IF;
 RETURN true;
END $$;

-- Projection is independent of target execution ownership and does not advance its version.
CREATE FUNCTION log_service_peer_project_corner(target_id text,corner text) RETURNS void LANGUAGE plpgsql AS $$
DECLARE target jsonb; after_value jsonb; value jsonb; key text:=corner||'_corner'; txid text:=pg_current_xact_id()::text;
BEGIN
 SELECT to_jsonb(m) INTO target FROM match_schedule m WHERE id::text=target_id FOR UPDATE;
 IF target IS NULL THEN RAISE EXCEPTION 'Bracket target missing' USING ERRCODE='23503'; END IF;
 value:=log_service_peer_corner_value(target_id,corner);
 IF target->key IS NOT DISTINCT FROM value THEN RETURN; END IF;
 INSERT INTO log_service_peer_apply_permits(source_transaction,entity_kind,entity_id,operation,effect_kind,fields,field_scopes,versions)
 VALUES(txid,'match_schedule',target_id,'patch','projection',jsonb_build_object(key,value),'{}','{}');
 UPDATE match_schedule m SET red_corner=p.red_corner,blue_corner=p.blue_corner
 FROM jsonb_populate_record(NULL::match_schedule,target||jsonb_build_object(key,value)) p WHERE m.id::text=target_id;
 SELECT to_jsonb(m) INTO after_value FROM match_schedule m WHERE id::text=target_id;
 PERFORM log_service_peer_audit('match_schedule',target_id,'update',target,after_value,'corner:'||corner);
END $$;

-- Deferred execution sees final transaction values; source result, target slot and receipts commit together.
CREATE FUNCTION log_service_peer_progress_match() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE old_row jsonb:='{}'; new_row jsonb:=to_jsonb(NEW); header record; target_id text; corner text; txid text:=pg_current_xact_id()::text;
BEGIN
 IF NOT(new_row ? 'next_match_schedule_id') OR NOT EXISTS(SELECT 1 FROM log_service_peer_local_control WHERE singleton AND enabled) THEN RETURN NULL; END IF;
 IF TG_OP='UPDATE' THEN old_row:=to_jsonb(OLD); END IF;
 IF TG_OP='UPDATE' AND old_row->'winner' IS NOT DISTINCT FROM new_row->'winner' AND old_row->'next_match_schedule_id' IS NOT DISTINCT FROM new_row->'next_match_schedule_id' AND old_row->'next_corner' IS NOT DISTINCT FROM new_row->'next_corner' THEN RETURN NULL; END IF;
 IF NOT EXISTS(SELECT 1 FROM log_service_peer_apply_context WHERE source_transaction=txid) THEN
  SELECT * INTO header FROM log_service_peer_local_groups WHERE source_transaction=txid;
  IF NOT FOUND THEN RAISE EXCEPTION 'Missing authorized progression provenance' USING ERRCODE='42501'; END IF;
  INSERT INTO log_service_peer_apply_context(source_transaction,origin_node_id,group_id,event_id,mode) VALUES(txid,header.origin_node_id,header.group_id,header.event_id,'projection');
 END IF;
 target_id:=old_row->>'next_match_schedule_id';corner:=old_row->>'next_corner';
 IF target_id IS NOT NULL AND corner IS NOT NULL THEN PERFORM log_service_peer_project_corner(target_id,corner); END IF;
 target_id:=new_row->>'next_match_schedule_id';corner:=new_row->>'next_corner';
 IF target_id IS NOT NULL THEN
  IF corner IS NULL OR target_id=new_row->>'id' THEN RAISE EXCEPTION 'Invalid progression reference' USING ERRCODE='42501'; END IF;
  PERFORM log_service_peer_project_corner(target_id,corner);
 END IF;
 RETURN NULL;
END $$;

-- The full local guard below retains version-2 behavior after the exact-permit and derived-corner checks.
CREATE OR REPLACE FUNCTION log_service_peer_local_capture() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE actor text; row_id text; before_row jsonb:='{}'; after_row jsonb:='{}'; delta jsonb;
 binding record; item record; scope text; scopes text[]:='{}'; patch jsonb;
 own record; grant_epoch bigint; fact record; header record; seq bigint;
 txid text:=pg_current_xact_id()::text; intent text:=coalesce(nullif(current_setting('log_service.peer_intent',true),''),'planning');
BEGIN
 IF log_service_peer_consume_permit(TG_TABLE_NAME,TG_OP,to_jsonb(OLD),to_jsonb(NEW)) THEN
  IF TG_OP='DELETE' THEN RETURN OLD; ELSE RETURN NEW; END IF;
 END IF;
 IF EXISTS(SELECT 1 FROM log_service_peer_apply_context WHERE source_transaction=pg_current_xact_id()::text AND mode='apply') THEN
  RAISE EXCEPTION 'Unpermitted replica side effect' USING ERRCODE='42501';
 END IF;
 PERFORM log_service_peer_guard_corner(TG_TABLE_NAME,TG_OP,to_jsonb(OLD),to_jsonb(NEW));
 SELECT node_id INTO actor FROM log_service_peer_local_control WHERE singleton AND enabled;
 IF actor IS NULL THEN IF TG_OP='DELETE' THEN RETURN OLD; ELSE RETURN NEW; END IF; END IF;
 IF intent NOT IN ('planning','execution') THEN RAISE EXCEPTION 'Invalid local ownership intent' USING ERRCODE='42501'; END IF;
 IF TG_OP<>'INSERT' THEN before_row:=to_jsonb(OLD); END IF;
 IF TG_OP<>'DELETE' THEN after_row:=to_jsonb(NEW); END IF;
 row_id:=coalesce(after_row->>'id',before_row->>'id');
 IF TG_OP='UPDATE' AND after_row->>'id' IS DISTINCT FROM before_row->>'id' THEN RAISE EXCEPTION 'Peer entity identity is immutable' USING ERRCODE='42501'; END IF;
 SELECT * INTO binding FROM log_service_peer_bindings WHERE entity_kind=TG_TABLE_NAME AND entity_id=row_id;
 IF NOT FOUND THEN RAISE EXCEPTION 'Peer entity requires explicit event/arena binding before write' USING ERRCODE='42501'; END IF;
 IF (coalesce(after_row->>'events_id',before_row->>'events_id',binding.event_id) <> binding.event_id)
  OR (TG_TABLE_NAME='events' AND row_id<>binding.event_id)
  OR (TG_TABLE_NAME='match_schedule' AND ((before_row||after_row)->>'arena')::integer IS DISTINCT FROM binding.arena)
 THEN RAISE EXCEPTION 'Peer event/arena reassignment requires coordinated binding transfer' USING ERRCODE='42501'; END IF;
 IF TG_OP='DELETE' THEN
  IF TG_TABLE_NAME='match_schedule' THEN RAISE EXCEPTION 'Mixed-ownership schedule deletion needs an explicit handler' USING ERRCODE='42501'; END IF;
  delta:=before_row-'id';
 ELSE
  SELECT coalesce(jsonb_object_agg(key,value),'{}') INTO delta FROM jsonb_each(after_row-'id') WHERE NOT (before_row ? key) OR before_row->key IS DISTINCT FROM value;
 END IF;
 IF delta='{}' THEN RETURN NEW; END IF;
 FOR item IN SELECT key FROM jsonb_each(delta) LOOP
  SELECT ownership_scope INTO scope FROM log_service_peer_field_policy WHERE entity_kind=TG_TABLE_NAME AND field_name=item.key;
  IF scope IS NULL THEN RAISE EXCEPTION 'Field missing from peer ownership policy' USING ERRCODE='42501'; END IF;
  IF scope='intent' THEN scope:=intent; END IF;
  IF NOT scope=ANY(scopes) THEN scopes:=array_append(scopes,scope); END IF;
 END LOOP;
 -- A physical row shared across events cannot acquire independent competing authorities.
 IF EXISTS(SELECT 1 FROM log_service_peer_ownership WHERE entity_kind=TG_TABLE_NAME AND entity_id=row_id AND event_id<>binding.event_id) THEN
  RAISE EXCEPTION 'Shared record requires one coordinated event authority' USING ERRCODE='42501';
 END IF;
 FOREACH scope IN ARRAY scopes LOOP
  SELECT * INTO own FROM log_service_peer_ownership WHERE event_id=binding.event_id AND entity_kind=TG_TABLE_NAME AND entity_id=row_id AND ownership_scope=scope FOR UPDATE;
  IF NOT FOUND THEN RAISE EXCEPTION 'Peer ownership must be provisioned before write' USING ERRCODE='42501'; END IF;
  SELECT authority_epoch INTO grant_epoch FROM log_service_peer_local_grants WHERE entity_kind=TG_TABLE_NAME AND entity_id=row_id AND ownership_scope=scope AND owner_node_id=actor;
  IF own.owner_node_id<>actor OR own.authority_epoch IS DISTINCT FROM grant_epoch OR own.arena<>binding.arena OR own.deleted THEN RAISE EXCEPTION 'Local owner or authority epoch is stale' USING ERRCODE='42501'; END IF;
  IF scope='execution' AND binding.arena<1 THEN RAISE EXCEPTION 'Execution requires an assigned arena' USING ERRCODE='42501'; END IF;
  SELECT * INTO header FROM log_service_peer_local_groups WHERE source_transaction=txid;
  IF FOUND AND header.event_id<>binding.event_id THEN RAISE EXCEPTION 'Cross-event peer transaction is unsupported' USING ERRCODE='42501'; END IF;
  IF NOT FOUND THEN
   INSERT INTO log_service_peer_streams(origin_node_id,event_id,applied_sequence,local_sequence) VALUES(actor,binding.event_id,0,1)
    ON CONFLICT(origin_node_id,event_id) DO UPDATE SET local_sequence=log_service_peer_streams.local_sequence+1 RETURNING local_sequence INTO seq;
   INSERT INTO log_service_peer_local_groups(source_transaction,group_id,origin_node_id,event_id,origin_sequence)
    VALUES(txid,log_service_peer_random_id(),actor,binding.event_id,seq);
  END IF;
  SELECT * INTO fact FROM log_service_peer_local_facts WHERE source_transaction=txid AND entity_kind=TG_TABLE_NAME AND entity_id=row_id AND ownership_scope=scope;
  IF FOUND AND fact.operation='delete' THEN RAISE EXCEPTION 'Tombstone cannot be recreated in the same transaction' USING ERRCODE='42501'; END IF;
  SELECT coalesce(jsonb_object_agg(d.key,d.value),'{}') INTO patch FROM jsonb_each(delta) d JOIN log_service_peer_field_policy p ON p.entity_kind=TG_TABLE_NAME AND p.field_name=d.key WHERE p.ownership_scope=scope OR (p.ownership_scope='intent' AND intent=scope);
  IF TG_OP='DELETE' THEN patch:='{}'; END IF;
  IF EXISTS(SELECT 1 FROM log_service_peer_local_facts f WHERE f.source_transaction=txid AND f.entity_kind=TG_TABLE_NAME AND f.entity_id=row_id AND f.ownership_scope<>scope AND EXISTS(SELECT 1 FROM jsonb_object_keys(patch) k WHERE f.fields ? k)) THEN
   RAISE EXCEPTION 'Shared field cannot be patched by two ownership scopes in one transaction' USING ERRCODE='42501';
  END IF;
  -- Fact existence is checked separately because the aggregate above always returns one row.
  IF fact.change_id IS NULL THEN
   INSERT INTO log_service_peer_local_facts(source_transaction,change_id,entity_kind,entity_id,ownership_scope,arena,authority_epoch,expected_version,result_version,operation,fields,reference_row)
    VALUES(txid,log_service_peer_random_id(),TG_TABLE_NAME,row_id,scope,binding.arena,own.authority_epoch,own.record_version,own.record_version+1,CASE WHEN TG_OP='DELETE' THEN 'delete' ELSE 'patch' END,patch,CASE WHEN TG_OP='DELETE' THEN before_row ELSE after_row END);
   UPDATE log_service_peer_ownership SET record_version=record_version+1,deleted=(TG_OP='DELETE') WHERE event_id=binding.event_id AND entity_kind=TG_TABLE_NAME AND entity_id=row_id AND ownership_scope=scope;
  ELSE
   UPDATE log_service_peer_local_facts SET reference_row=CASE WHEN TG_OP='DELETE' THEN before_row ELSE after_row END,fields=CASE WHEN TG_OP='DELETE' THEN '{}'::jsonb ELSE fields||patch END,operation=CASE WHEN TG_OP='DELETE' THEN 'delete' ELSE 'patch' END WHERE source_transaction=txid AND entity_kind=TG_TABLE_NAME AND entity_id=row_id AND ownership_scope=scope;
   IF TG_OP='DELETE' THEN UPDATE log_service_peer_ownership SET deleted=true WHERE event_id=binding.event_id AND entity_kind=TG_TABLE_NAME AND entity_id=row_id AND ownership_scope=scope; END IF;
  END IF;
 END LOOP;
 IF (SELECT count(*) FROM log_service_peer_local_facts WHERE source_transaction=txid)>256 THEN RAISE EXCEPTION 'Peer transaction exceeds change limit' USING ERRCODE='54000'; END IF;
 IF TG_OP='DELETE' THEN RETURN OLD; ELSE RETURN NEW; END IF;
END $$;


DO $$ BEGIN
 IF to_regclass(format('%I.match_schedule',current_schema())) IS NOT NULL THEN
  CREATE CONSTRAINT TRIGGER log_service_peer_progression AFTER INSERT OR UPDATE ON match_schedule
   DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION log_service_peer_progress_match();
 END IF;
END $$;

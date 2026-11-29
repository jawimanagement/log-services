-- Forward-only source infrastructure upgrade: authority registry and trusted provisioning for new records.
-- Provisioning derives bindings from replicated business references plus this local registry, never
-- from ownership claims inside a payload. Existing record ownership changes still need a fenced transfer.
CREATE TABLE log_service_peer_authorities (
 scope_id text NOT NULL CHECK(scope_id ~ '^[0-7][0-9A-HJKMNP-TV-Z]{25}$'),
 ownership_scope text NOT NULL CHECK(ownership_scope IN ('planning','execution')),
 arena integer NOT NULL CHECK(arena>=0),
 owner_node_id text NOT NULL CHECK(owner_node_id ~ '^[0-7][0-9A-HJKMNP-TV-Z]{25}$'),
 authority_epoch bigint NOT NULL CHECK(authority_epoch BETWEEN 1 AND 9007199254740991),
 origin text NOT NULL CHECK(origin IN ('configured','derived')),
 assigned_by text CHECK(assigned_by IS NULL OR assigned_by ~ '^[0-7][0-9A-HJKMNP-TV-Z]{25}$'),
 assigned_at timestamptz NOT NULL DEFAULT now(),
 PRIMARY KEY(scope_id,ownership_scope,arena),
 CHECK((ownership_scope='planning')=(arena=0)),
 CHECK(scope_id<>'00000000000000000000000000' OR ownership_scope='planning'),
 CHECK((origin='configured')=(assigned_by IS NOT NULL))
);

-- Arena 0 means "not delegated": its execution belongs to the event planning owner, like any undelegated
-- arena, so unassigned draws can be created. Transfers still require arena >= 1.
DO $$ DECLARE item record; BEGIN
 FOR item IN SELECT conname FROM pg_constraint WHERE conrelid='log_service_peer_ownership'::regclass AND contype='c' AND pg_get_constraintdef(oid) LIKE '%execution%' AND pg_get_constraintdef(oid) LIKE '%arena > 0%' LOOP
  EXECUTE format('ALTER TABLE log_service_peer_ownership DROP CONSTRAINT %I',item.conname);
 END LOOP;
END $$;

-- Running fact count per local transaction, maintained by the version-5 guard.
ALTER TABLE log_service_peer_local_groups ADD COLUMN fact_count integer NOT NULL DEFAULT 0 CHECK(fact_count >= 0);

-- Activation provenance for the source guard; enabling never happens implicitly.
ALTER TABLE log_service_peer_local_control ADD COLUMN enabled_by text, ADD COLUMN enabled_at timestamptz;

-- category.code (a CategoryCode enum since the initial business migration) was missing from the version-2
-- policy, so guarded category writes would fail closed. It is a catalog planning field.
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('category','code','planning');

-- Shared catalog rows have no event column; one designated planning owner holds the reserved catalog scope.
CREATE FUNCTION log_service_peer_is_catalog(kind text) RETURNS boolean LANGUAGE sql IMMUTABLE AS $$
 SELECT kind IN ('athletes','category','age_group','weight_class','weight')
$$;

-- Bind one record and create its version-0 ownership/grants from the local registry. Writers and
-- receivers run the same derivation, so a mismatched registry surfaces as an authority conflict.
-- Adoption binds an existing row for baseline activation and skips event derivation.
CREATE FUNCTION log_service_peer_provision_row(kind text,record_id text,row_value jsonb,writer text,v_local text,adopting boolean) RETURNS void LANGUAGE plpgsql AS $$
DECLARE v_catalog constant text:='00000000000000000000000000'; v_pattern constant text:='^[0-7][0-9A-HJKMNP-TV-Z]{25}$';
 v_scope_id text; v_arena integer:=0; v_parent record; v_parent_kind text; v_parent_column text;
 v_planning record; v_execution record; v_owner_node text; v_owner_epoch bigint; v_scope text; v_exists boolean;
BEGIN
 IF EXISTS(SELECT 1 FROM log_service_peer_bindings b WHERE b.entity_kind=kind AND b.entity_id=record_id) THEN RETURN; END IF;
 IF v_local IS NULL OR v_local !~ v_pattern THEN RAISE EXCEPTION 'Peer provisioning requires the local node identity' USING ERRCODE='42501'; END IF;
 IF NOT EXISTS(SELECT 1 FROM log_service_peer_field_policy p WHERE p.entity_kind=kind) THEN
  RAISE EXCEPTION 'Entity is outside the peer ownership policy' USING ERRCODE='42501';
 END IF;
 IF record_id IS NULL OR record_id !~ v_pattern OR writer IS NULL OR writer !~ v_pattern THEN
  RAISE EXCEPTION 'Peer record and writer need canonical identities' USING ERRCODE='42501';
 END IF;
 EXECUTE format('SELECT EXISTS(SELECT 1 FROM %I WHERE id=$1::bpchar)',kind) INTO v_exists USING record_id;
 IF v_exists AND NOT adopting THEN RAISE EXCEPTION 'Existing record requires explicit baseline provisioning' USING ERRCODE='55000'; END IF;
 IF adopting AND NOT v_exists THEN RAISE EXCEPTION 'Adoption requires an existing record' USING ERRCODE='42501'; END IF;
 IF log_service_peer_is_catalog(kind) THEN v_scope_id:=v_catalog;
 ELSIF kind='events' THEN v_scope_id:=record_id;
 ELSIF kind IN ('participant','weight_verification') THEN v_parent_kind:='participant_team'; v_parent_column:='participant_team_id';
 ELSIF kind='weight_verification_calls' THEN v_parent_kind:='weight_verification'; v_parent_column:='weight_verification_id';
 ELSIF kind IN ('match_schedule_calls','scores','final_score','winner') THEN v_parent_kind:='match_schedule'; v_parent_column:='match_schedule_id';
 ELSE v_scope_id:=row_value->>'events_id';
 END IF;
 IF v_parent_kind IS NOT NULL THEN
  SELECT * INTO v_parent FROM log_service_peer_bindings b WHERE b.entity_kind=v_parent_kind AND b.entity_id=row_value->>v_parent_column;
  IF NOT FOUND THEN RAISE EXCEPTION 'Peer parent record has no ownership binding' USING ERRCODE='23503'; END IF;
  v_scope_id:=v_parent.event_id;
  IF v_parent_kind='match_schedule' THEN v_arena:=v_parent.arena; END IF;
 END IF;
 IF kind='match_schedule' THEN v_arena:=coalesce((row_value->>'arena')::integer,0); END IF;
 IF row_value ? 'events_id' AND row_value->>'events_id' IS DISTINCT FROM v_scope_id THEN
  RAISE EXCEPTION 'Peer record event differs from its parent scope' USING ERRCODE='42501';
 END IF;
 IF v_scope_id IS NULL OR v_scope_id !~ v_pattern OR v_arena<0 THEN RAISE EXCEPTION 'Peer record has no valid event scope' USING ERRCODE='42501'; END IF;
 IF (v_scope_id=v_catalog)<>log_service_peer_is_catalog(kind) THEN
  RAISE EXCEPTION 'Only shared catalog records use the catalog scope' USING ERRCODE='42501';
 END IF;
 IF kind='events' AND NOT adopting THEN
  SELECT * INTO v_planning FROM log_service_peer_authorities a WHERE a.scope_id=v_catalog AND a.ownership_scope='planning' AND a.arena=0;
  IF NOT FOUND THEN RAISE EXCEPTION 'Shared catalog authority is not provisioned' USING ERRCODE='42704'; END IF;
  IF v_planning.owner_node_id<>writer THEN RAISE EXCEPTION 'Only the shared catalog authority can create events' USING ERRCODE='42501'; END IF;
  INSERT INTO log_service_peer_authorities(scope_id,ownership_scope,arena,owner_node_id,authority_epoch,origin)
   VALUES(record_id,'planning',0,writer,1,'derived') ON CONFLICT DO NOTHING;
 END IF;
 SELECT * INTO v_planning FROM log_service_peer_authorities a WHERE a.scope_id=v_scope_id AND a.ownership_scope='planning' AND a.arena=0;
 IF NOT FOUND THEN RAISE EXCEPTION 'Peer planning authority is not provisioned for this scope' USING ERRCODE='42704'; END IF;
 INSERT INTO log_service_peer_bindings(entity_kind,entity_id,event_id,arena) VALUES(kind,record_id,v_scope_id,v_arena);
 FOR v_scope IN SELECT DISTINCT s.value FROM log_service_peer_field_policy p
  CROSS JOIN LATERAL unnest(CASE WHEN p.ownership_scope='intent' THEN ARRAY['planning','execution'] ELSE ARRAY[p.ownership_scope] END) s(value)
  WHERE p.entity_kind=kind ORDER BY s.value LOOP
  v_owner_node:=v_planning.owner_node_id; v_owner_epoch:=v_planning.authority_epoch;
  IF v_scope='execution' THEN
   -- Undelegated arenas execute under the event planning owner until a fenced transfer assigns them.
   SELECT * INTO v_execution FROM log_service_peer_authorities a WHERE a.scope_id=v_scope_id AND a.ownership_scope='execution' AND a.arena=v_arena;
   IF FOUND THEN v_owner_node:=v_execution.owner_node_id; v_owner_epoch:=v_execution.authority_epoch; END IF;
  END IF;
  INSERT INTO log_service_peer_ownership(event_id,entity_kind,entity_id,ownership_scope,arena,owner_node_id,authority_epoch,record_version)
   VALUES(v_scope_id,kind,record_id,v_scope,v_arena,v_owner_node,v_owner_epoch,0);
  IF v_owner_node=v_local THEN
   INSERT INTO log_service_peer_local_grants(entity_kind,entity_id,ownership_scope,owner_node_id,authority_epoch)
    VALUES(kind,record_id,v_scope,v_local,v_owner_epoch);
  END IF;
 END LOOP;
END $$;

-- New records provision against the enabled local identity; existing rows are never bound implicitly.
CREATE FUNCTION log_service_peer_provision(kind text,record_id text,row_value jsonb,writer text) RETURNS void LANGUAGE plpgsql AS $$
DECLARE v_local text;
BEGIN
 SELECT c.node_id INTO v_local FROM log_service_peer_local_control c WHERE c.singleton AND c.enabled;
 IF v_local IS NULL THEN RAISE EXCEPTION 'Peer provisioning requires enabled source guards' USING ERRCODE='42501'; END IF;
 PERFORM log_service_peer_provision_row(kind,record_id,row_value,writer,v_local,false);
END $$;

-- Bind up to max_rows existing unbound rows of one scope in dependency order and return how many were bound.
-- Every installation adopting identical data derives identical bindings, owners and version-0 fences.
CREATE FUNCTION log_service_peer_adopt_scope(scope text,v_local text,max_rows integer) RETURNS integer LANGUAGE plpgsql AS $$
DECLARE v_catalog constant text:='00000000000000000000000000'; item record; v_row jsonb; v_done integer:=0; v_predicate text;
BEGIN
 IF max_rows<1 OR max_rows>10000 THEN RAISE EXCEPTION 'Adoption batch must be between 1 and 10000 rows' USING ERRCODE='22023'; END IF;
 FOR item IN SELECT * FROM (VALUES
  (1,'age_group',NULL::text,NULL::text),(2,'category',NULL,NULL),(3,'weight_class',NULL,NULL),(4,'weight',NULL,NULL),(5,'athletes',NULL,NULL),
  (10,'events',NULL,NULL),(11,'contingent',NULL,NULL),(12,'participant_team',NULL,NULL),(13,'draw',NULL,NULL),(14,'match_schedule',NULL,NULL),
  (15,'participant','participant_team','participant_team_id'),(16,'weight_verification','participant_team','participant_team_id'),
  (17,'weight_verification_calls','weight_verification','weight_verification_id'),(18,'match_schedule_calls','match_schedule','match_schedule_id'),
  (19,'scores','match_schedule','match_schedule_id'),(20,'final_score','match_schedule','match_schedule_id'),(21,'winner','match_schedule','match_schedule_id')
 ) AS k(position,kind,parent,parent_column) ORDER BY position LOOP
  EXIT WHEN v_done>=max_rows;
  IF to_regclass(format('%I.%I',current_schema(),item.kind)) IS NULL THEN CONTINUE; END IF;
  IF (scope=v_catalog)<>log_service_peer_is_catalog(item.kind) THEN CONTINUE; END IF;
  IF scope=v_catalog THEN v_predicate:='true';
  ELSIF item.kind='events' THEN v_predicate:='t.id=$1::bpchar';
  ELSIF item.parent IS NOT NULL THEN
   v_predicate:=format('EXISTS(SELECT 1 FROM log_service_peer_bindings p WHERE p.entity_kind=%L AND p.entity_id=t.%I::text AND p.event_id=$1)',item.parent,item.parent_column);
  ELSE v_predicate:='t.events_id=$1::bpchar';
  END IF;
  FOR v_row IN EXECUTE format('SELECT to_jsonb(t) FROM %I t WHERE NOT EXISTS(SELECT 1 FROM log_service_peer_bindings b WHERE b.entity_kind=%L AND b.entity_id=t.id::text) AND %s ORDER BY t.id LIMIT %s',
   item.kind,item.kind,v_predicate,max_rows-v_done) USING scope LOOP
   PERFORM log_service_peer_provision_row(item.kind,v_row->>'id',v_row,v_local,v_local,true);
   v_done:=v_done+1;
  END LOOP;
 END LOOP;
 RETURN v_done;
END $$;

-- Local inserts provision before the capture guard (triggers fire by name). Replica application provisions
-- explicitly with its origin identity before validating, so apply-mode inserts are skipped here.
CREATE FUNCTION log_service_peer_bind_new() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE v_actor text; v_row jsonb:=to_jsonb(NEW);
BEGIN
 SELECT c.node_id INTO v_actor FROM log_service_peer_local_control c WHERE c.singleton AND c.enabled;
 IF v_actor IS NULL OR EXISTS(SELECT 1 FROM log_service_peer_apply_context x WHERE x.source_transaction=pg_current_xact_id()::text AND x.mode='apply') THEN
  RETURN NEW;
 END IF;
 PERFORM log_service_peer_provision(TG_TABLE_NAME,v_row->>'id',v_row,v_actor);
 RETURN NEW;
END $$;

DO $$ DECLARE item text; BEGIN
 FOR item IN SELECT DISTINCT entity_kind FROM log_service_peer_field_policy LOOP
  IF to_regclass(format('%I.%I',current_schema(),item)) IS NOT NULL THEN
   EXECUTE format('CREATE TRIGGER log_service_peer_bind BEFORE INSERT ON %I FOR EACH ROW EXECUTE FUNCTION log_service_peer_bind_new()',item);
  END IF;
 END LOOP;
END $$;

-- Version-5 guard: an unassigned schedule stores arena NULL but binds arena 0; compare them as equal.
-- The change limit rises from 256 to 4096 so complete draws and schedule generation stay one atomic group.
-- Everything else matches the version-3 guard.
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
  OR (TG_TABLE_NAME='match_schedule' AND coalesce(((before_row||after_row)->>'arena')::integer,0) IS DISTINCT FROM binding.arena)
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
   -- A running header count replaces a per-row count(*) over all facts of the transaction.
   UPDATE log_service_peer_local_groups SET fact_count=fact_count+1 WHERE source_transaction=txid RETURNING fact_count INTO seq;
   IF seq>4096 THEN RAISE EXCEPTION 'Peer transaction exceeds change limit' USING ERRCODE='54000'; END IF;
  ELSE
   UPDATE log_service_peer_local_facts SET reference_row=CASE WHEN TG_OP='DELETE' THEN before_row ELSE after_row END,fields=CASE WHEN TG_OP='DELETE' THEN '{}'::jsonb ELSE fields||patch END,operation=CASE WHEN TG_OP='DELETE' THEN 'delete' ELSE 'patch' END WHERE source_transaction=txid AND entity_kind=TG_TABLE_NAME AND entity_id=row_id AND ownership_scope=scope;
   IF TG_OP='DELETE' THEN UPDATE log_service_peer_ownership SET deleted=true WHERE event_id=binding.event_id AND entity_kind=TG_TABLE_NAME AND entity_id=row_id AND ownership_scope=scope; END IF;
  END IF;
 END LOOP;

 IF TG_OP='DELETE' THEN RETURN OLD; ELSE RETURN NEW; END IF;
END $$;

-- Move a pending, never-scored schedule between arenas whose execution the planning owner also holds.
-- Writers (trigger) and receivers (before validation) run the same checks, so bindings stay identical.
CREATE FUNCTION log_service_peer_reassign_arena(record_id text,new_arena integer,writer text) RETURNS void LANGUAGE plpgsql AS $$
DECLARE v_binding record; v_planning record; v_execution record; v_target record; v_local text; v_status text; v_child text; v_used boolean;
BEGIN
 SELECT * INTO v_binding FROM log_service_peer_bindings WHERE entity_kind='match_schedule' AND entity_id=record_id FOR UPDATE;
 IF NOT FOUND OR v_binding.arena=coalesce(new_arena,0) THEN RETURN; END IF;
 new_arena:=coalesce(new_arena,0);
 IF new_arena<0 THEN RAISE EXCEPTION 'Invalid arena' USING ERRCODE='42501'; END IF;
 SELECT c.node_id INTO v_local FROM log_service_peer_local_control c WHERE c.singleton AND c.enabled;
 IF v_local IS NULL THEN RAISE EXCEPTION 'Arena reassignment requires enabled source guards' USING ERRCODE='42501'; END IF;
 SELECT * INTO v_planning FROM log_service_peer_ownership WHERE event_id=v_binding.event_id AND entity_kind='match_schedule' AND entity_id=record_id AND ownership_scope='planning' FOR UPDATE;
 IF NOT FOUND OR v_planning.owner_node_id<>writer OR v_planning.deleted THEN RAISE EXCEPTION 'Only the planning owner can move a schedule between arenas' USING ERRCODE='42501'; END IF;
 SELECT m.status::text INTO v_status FROM match_schedule m WHERE m.id=record_id::bpchar;
 IF v_status IS DISTINCT FROM 'pending' THEN RAISE EXCEPTION 'Only a pending schedule can move between arenas' USING ERRCODE='42501'; END IF;
 FOREACH v_child IN ARRAY ARRAY['match_schedule_calls','scores','final_score','winner'] LOOP
  IF to_regclass(format('%I.%I',current_schema(),v_child)) IS NOT NULL THEN
   EXECUTE format('SELECT EXISTS(SELECT 1 FROM %I WHERE match_schedule_id=$1::bpchar)',v_child) INTO v_used USING record_id;
   IF v_used THEN RAISE EXCEPTION 'A schedule with calls or results cannot move between arenas' USING ERRCODE='42501'; END IF;
  END IF;
 END LOOP;
 SELECT * INTO v_execution FROM log_service_peer_ownership WHERE event_id=v_binding.event_id AND entity_kind='match_schedule' AND entity_id=record_id AND ownership_scope='execution' FOR UPDATE;
 IF FOUND AND (v_execution.owner_node_id<>writer OR v_execution.deleted) THEN
  RAISE EXCEPTION 'A delegated arena needs a fenced transfer before its schedules move' USING ERRCODE='42501';
 END IF;
 SELECT owner_node_id,authority_epoch INTO v_target FROM log_service_peer_authorities WHERE scope_id=v_binding.event_id AND ((ownership_scope='execution' AND arena=new_arena) OR (ownership_scope='planning' AND arena=0))
  ORDER BY ownership_scope='execution' DESC LIMIT 1;
 IF NOT FOUND OR v_target.owner_node_id<>writer THEN RAISE EXCEPTION 'The target arena is delegated to another node' USING ERRCODE='42501'; END IF;
 UPDATE log_service_peer_bindings SET arena=new_arena WHERE entity_kind='match_schedule' AND entity_id=record_id;
 UPDATE log_service_peer_ownership SET arena=new_arena WHERE event_id=v_binding.event_id AND entity_kind='match_schedule' AND entity_id=record_id AND ownership_scope='planning';
 DELETE FROM log_service_peer_local_grants WHERE entity_kind='match_schedule' AND entity_id=record_id AND ownership_scope='execution';
 IF v_execution.entity_id IS NOT NULL THEN
  UPDATE log_service_peer_ownership SET arena=new_arena,authority_epoch=v_target.authority_epoch WHERE event_id=v_binding.event_id AND entity_kind='match_schedule' AND entity_id=record_id AND ownership_scope='execution';
 ELSE
  INSERT INTO log_service_peer_ownership(event_id,entity_kind,entity_id,ownership_scope,arena,owner_node_id,authority_epoch,record_version)
   VALUES(v_binding.event_id,'match_schedule',record_id,'execution',new_arena,writer,v_target.authority_epoch,0);
 END IF;
 IF writer=v_local THEN
  INSERT INTO log_service_peer_local_grants(entity_kind,entity_id,ownership_scope,owner_node_id,authority_epoch) VALUES('match_schedule',record_id,'execution',writer,v_target.authority_epoch);
 END IF;
END $$;

-- Local arena changes rebind before the capture guard; receivers call the function explicitly.
CREATE FUNCTION log_service_peer_arena_change() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE v_actor text;
BEGIN
 SELECT c.node_id INTO v_actor FROM log_service_peer_local_control c WHERE c.singleton AND c.enabled;
 IF v_actor IS NULL OR EXISTS(SELECT 1 FROM log_service_peer_apply_context x WHERE x.source_transaction=pg_current_xact_id()::text AND x.mode='apply') THEN RETURN NEW; END IF;
 PERFORM log_service_peer_reassign_arena(NEW.id::text,(to_jsonb(NEW)->>'arena')::integer,v_actor);
 RETURN NEW;
END $$;

DO $$ BEGIN
 IF EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema=current_schema() AND table_name='match_schedule' AND column_name='arena') THEN
  CREATE TRIGGER log_service_peer_arena BEFORE UPDATE OF arena ON match_schedule FOR EACH ROW EXECUTE FUNCTION log_service_peer_arena_change();
 END IF;
END $$;

-- Lookups compare in the column's own type so CHAR(26) primary keys and foreign-key indexes are used.
-- These replace the version-3 bracket projection functions with identical behaviour.
CREATE OR REPLACE FUNCTION log_service_peer_corner_value(target_id text,corner text,target_value jsonb DEFAULT NULL) RETURNS jsonb LANGUAGE plpgsql AS $$
DECLARE feeder record; target jsonb; count integer;
BEGIN
 IF corner NOT IN ('red','blue') THEN RAISE EXCEPTION 'Invalid bracket corner' USING ERRCODE='42501'; END IF;
 SELECT coalesce(target_value,to_jsonb(m)) INTO target FROM match_schedule m WHERE id=target_id::bpchar;
 IF target IS NULL THEN target:=target_value; END IF;
 IF target IS NULL THEN RAISE EXCEPTION 'Bracket target missing' USING ERRCODE='23503'; END IF;
 SELECT count(*) INTO count FROM match_schedule WHERE next_match_schedule_id=target_id::bpchar AND next_corner::text=corner;
 IF count>1 THEN RAISE EXCEPTION 'Ambiguous bracket feeder' USING ERRCODE='42501'; END IF;
 IF count=0 THEN RETURN 'null'::jsonb; END IF;
 SELECT * INTO feeder FROM match_schedule WHERE next_match_schedule_id=target_id::bpchar AND next_corner::text=corner;
 IF feeder.id::text=target->>'id' OR feeder.events_id::text<>target->>'events_id' OR feeder.weight_id::text<>target->>'weight_id' OR feeder.pool<>(target->>'pool')::integer OR feeder.schedule_type::text<>target->>'schedule_type' THEN
  RAISE EXCEPTION 'Invalid cross-bracket progression' USING ERRCODE='42501';
 END IF;
 IF feeder.winner IS NOT NULL AND feeder.winner IS DISTINCT FROM feeder.red_corner AND feeder.winner IS DISTINCT FROM feeder.blue_corner THEN
  RAISE EXCEPTION 'Winner is not a feeder team' USING ERRCODE='42501';
 END IF;
 RETURN coalesce(to_jsonb(feeder.winner),'null');
END $$;

CREATE OR REPLACE FUNCTION log_service_peer_guard_corner(kind text,operation text,before_value jsonb,after_value jsonb) RETURNS void LANGUAGE plpgsql AS $$
DECLARE corner text; key text; expected jsonb; record_id text;
BEGIN
 IF kind<>'match_schedule' OR operation='DELETE' OR NOT EXISTS(SELECT 1 FROM log_service_peer_local_control WHERE singleton AND enabled) THEN RETURN; END IF;
 record_id:=after_value->>'id';
 FOREACH corner IN ARRAY ARRAY['red','blue'] LOOP
  key:=corner||'_corner';
  IF NOT(after_value ? key) OR (before_value ? key AND before_value->key IS NOT DISTINCT FROM after_value->key) THEN CONTINUE; END IF;
  IF EXISTS(SELECT 1 FROM match_schedule WHERE next_match_schedule_id=record_id::bpchar AND next_corner::text=corner) THEN
   expected:=log_service_peer_corner_value(record_id,corner,after_value);
   IF after_value->key IS DISTINCT FROM expected THEN RAISE EXCEPTION 'Derived bracket corner cannot be overwritten' USING ERRCODE='42501'; END IF;
  END IF;
 END LOOP;
END $$;

CREATE OR REPLACE FUNCTION log_service_peer_project_corner(target_id text,corner text) RETURNS void LANGUAGE plpgsql AS $$
DECLARE target jsonb; after_value jsonb; value jsonb; key text:=corner||'_corner'; txid text:=pg_current_xact_id()::text;
BEGIN
 SELECT to_jsonb(m) INTO target FROM match_schedule m WHERE id=target_id::bpchar FOR UPDATE;
 IF target IS NULL THEN RAISE EXCEPTION 'Bracket target missing' USING ERRCODE='23503'; END IF;
 value:=log_service_peer_corner_value(target_id,corner);
 IF target->key IS NOT DISTINCT FROM value THEN RETURN; END IF;
 INSERT INTO log_service_peer_apply_permits(source_transaction,entity_kind,entity_id,operation,effect_kind,fields,field_scopes,versions)
 VALUES(txid,'match_schedule',target_id,'patch','projection',jsonb_build_object(key,value),'{}','{}');
 UPDATE match_schedule m SET red_corner=p.red_corner,blue_corner=p.blue_corner
 FROM jsonb_populate_record(NULL::match_schedule,target||jsonb_build_object(key,value)) p WHERE m.id=target_id::bpchar;
 SELECT to_jsonb(m) INTO after_value FROM match_schedule m WHERE id=target_id::bpchar;
 PERFORM log_service_peer_audit('match_schedule',target_id,'update',target,after_value,'corner:'||corner);
END $$;

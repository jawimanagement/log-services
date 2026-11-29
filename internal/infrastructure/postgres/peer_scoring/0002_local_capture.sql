-- Forward-only source infrastructure upgrade. Disabled until bindings/grants are explicitly provisioned.
ALTER TABLE log_service_peer_streams ADD COLUMN local_sequence bigint NOT NULL DEFAULT 0
    CHECK (local_sequence BETWEEN 0 AND 9007199254740991);
CREATE TABLE log_service_peer_local_control (
 singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
 node_id text NOT NULL CHECK(node_id ~ '^[0-7][0-9A-HJKMNP-TV-Z]{25}$'), enabled boolean NOT NULL DEFAULT false
);
CREATE TABLE log_service_peer_bindings (
 entity_kind text NOT NULL, entity_id text NOT NULL CHECK(entity_id ~ '^[0-7][0-9A-HJKMNP-TV-Z]{25}$'), event_id text NOT NULL CHECK(event_id ~ '^[0-7][0-9A-HJKMNP-TV-Z]{25}$'),
 arena integer NOT NULL CHECK(arena>=0), PRIMARY KEY(entity_kind,entity_id)
);
CREATE TABLE log_service_peer_local_grants (
 entity_kind text NOT NULL, entity_id text NOT NULL, ownership_scope text NOT NULL,
 owner_node_id text NOT NULL, authority_epoch bigint NOT NULL CHECK(authority_epoch>0),
 PRIMARY KEY(entity_kind,entity_id,ownership_scope),
 FOREIGN KEY(entity_kind,entity_id) REFERENCES log_service_peer_bindings(entity_kind,entity_id)
);
CREATE TABLE log_service_peer_field_policy (
 entity_kind text NOT NULL, field_name text NOT NULL,
 ownership_scope text NOT NULL CHECK(ownership_scope IN ('planning','execution','intent')),
 PRIMARY KEY(entity_kind,field_name)
);
CREATE TABLE log_service_peer_local_groups (
 source_transaction text PRIMARY KEY,
 group_id text NOT NULL UNIQUE,
 origin_node_id text NOT NULL, event_id text NOT NULL,
 origin_sequence bigint NOT NULL CHECK(origin_sequence>0),
 sealed_content bytea, digest text,
 captured boolean NOT NULL DEFAULT false,
 UNIQUE(origin_node_id,event_id,origin_sequence),
 CHECK((sealed_content IS NULL)=(digest IS NULL)),
 CHECK(digest IS NULL OR digest ~ '^[0-9a-f]{64}$'),
 CHECK(NOT captured OR digest IS NOT NULL)
);
CREATE TABLE log_service_peer_local_facts (
 source_transaction text NOT NULL REFERENCES log_service_peer_local_groups(source_transaction),
 change_id text NOT NULL UNIQUE,
 fact_order bigint GENERATED ALWAYS AS IDENTITY,
 entity_kind text NOT NULL, entity_id text NOT NULL,
 ownership_scope text NOT NULL CHECK(ownership_scope IN ('planning','execution')),
 arena integer NOT NULL, authority_epoch bigint NOT NULL,
 expected_version bigint NOT NULL, result_version bigint NOT NULL,
 operation text NOT NULL CHECK(operation IN ('patch','delete')),
 fields jsonb NOT NULL, reference_row jsonb NOT NULL,
 PRIMARY KEY(source_transaction,entity_kind,entity_id,ownership_scope),
 CHECK(result_version=expected_version+1)
);
CREATE INDEX log_service_peer_local_pending_idx ON log_service_peer_local_groups(captured,origin_sequence);

INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('age_group','external_id','planning');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('age_group','name','planning');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('age_group','min_age','planning');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('age_group','max_age','planning');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('athletes','national_id','planning');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('athletes','name','planning');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('athletes','gender','planning');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('athletes','dob','planning');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('athletes','avatar','planning');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('category','external_id','planning');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('category','name','planning');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('category','min_athlete','planning');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('category','max_athlete','planning');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('contingent','external_id','planning');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('contingent','events_id','planning');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('contingent','name','planning');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('contingent','flag','planning');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('draw','pool','planning');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('draw','draw_type','planning');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('draw','events_id','planning');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('draw','weight_id','planning');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('draw','match_schedule_id','planning');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('draw','draw_number','planning');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('draw','corner','planning');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('draw','participant_team_id','planning');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('draw','created_at','planning');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('draw','created_by','planning');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('draw','updated_at','planning');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('draw','updated_by','planning');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('events','external_id','planning');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('events','name','planning');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('events','arena','planning');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('final_score','score_type','execution');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('final_score','score','execution');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('final_score','match_schedule_id','execution');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('final_score','participant_team_id','execution');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('final_score','round','execution');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('final_score','increment','execution');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('final_score','created_at','execution');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('final_score','created_by','execution');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('match_schedule','events_id','planning');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('match_schedule','weight_id','planning');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('match_schedule','arena','planning');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('match_schedule','schedule_type','planning');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('match_schedule','bracket_number','planning');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('match_schedule','schedule_number','planning');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('match_schedule','pool','planning');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('match_schedule','round','planning');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('match_schedule','qualification','planning');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('match_schedule','red_corner','intent');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('match_schedule','blue_corner','intent');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('match_schedule','date','planning');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('match_schedule','session','planning');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('match_schedule','winner','execution');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('match_schedule','next_match_schedule_id','planning');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('match_schedule','next_corner','planning');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('match_schedule','status','execution');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('match_schedule','properties','execution');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('match_schedule','created_at','planning');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('match_schedule','updated_at','intent');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('match_schedule','created_by','planning');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('match_schedule','updated_by','intent');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('match_schedule_calls','match_schedule_id','execution');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('match_schedule_calls','participant_team_id','execution');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('match_schedule_calls','call_count','execution');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('match_schedule_calls','created_at','execution');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('match_schedule_calls','created_by','execution');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('participant','external_id','planning');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('participant','athletes_id','planning');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('participant','valid','planning');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('participant','participant_team_id','planning');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('participant_team','weight_id','planning');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('participant_team','contingent_id','planning');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('participant_team','events_id','planning');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('scores','score_type','execution');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('scores','score','execution');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('scores','match_schedule_id','execution');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('scores','participant_team_id','execution');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('scores','round','execution');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('scores','increment','execution');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('scores','status','execution');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('scores','created_at','execution');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('scores','created_by','execution');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('weight','external_id','planning');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('weight','category_id','planning');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('weight','age_group_id','planning');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('weight','weight_class_id','planning');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('weight','gender','planning');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('weight','min_weight','planning');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('weight','max_weight','planning');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('weight_class','external_id','planning');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('weight_class','name','planning');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('weight_verification','participant_team_id','planning');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('weight_verification','weight_id','planning');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('weight_verification','verified_by','planning');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('weight_verification','verified_at','planning');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('weight_verification','status','planning');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('weight_verification_calls','weight_verification_id','planning');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('weight_verification_calls','call_count','planning');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('weight_verification_calls','created_at','planning');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('weight_verification_calls','created_by','planning');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('winner','events_id','execution');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('winner','participant_team_id','execution');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('winner','contingent_id','execution');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('winner','match_schedule_id','execution');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('winner','weight_id','execution');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('winner','rank','execution');
INSERT INTO log_service_peer_field_policy(entity_kind,field_name,ownership_scope) VALUES ('winner','winner_status','execution');

-- UUID randomness encoded in the canonical 26-character ULID alphabet. IDs are not clock cursors.
CREATE FUNCTION log_service_peer_random_id() RETURNS text LANGUAGE plpgsql AS $$
DECLARE bits bit(130):=B'00'||('x'||replace(gen_random_uuid()::text,'-',''))::bit(128);
 alphabet text:='0123456789ABCDEFGHJKMNPQRSTVWXYZ'; result text:=''; i integer;
BEGIN
 FOR i IN 0..25 LOOP result:=result||substr(alphabet,substring(bits FROM i*5+1 FOR 5)::integer+1,1); END LOOP;
 RETURN result;
END $$;

-- Statement lock ordering matches scoringTransaction and the existing audit/copy guard.
CREATE FUNCTION log_service_peer_local_lock() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF EXISTS(SELECT 1 FROM log_service_peer_local_control WHERE singleton AND enabled) THEN
  PERFORM pg_advisory_xact_lock(684261935);
 END IF;
 RETURN NULL;
END $$;

-- Enforce registered ownership at every physical row write and journal the scoped delta atomically.
CREATE FUNCTION log_service_peer_local_capture() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE actor text; row_id text; before_row jsonb:='{}'; after_row jsonb:='{}'; delta jsonb;
 binding record; item record; scope text; scopes text[]:='{}'; patch jsonb;
 own record; grant_epoch bigint; fact record; header record; seq bigint;
 txid text:=pg_current_xact_id()::text; intent text:=coalesce(nullif(current_setting('log_service.peer_intent',true),''),'planning');
BEGIN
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

-- Deferred audit coverage prevents unaudited direct writes from committing while peer mode is enabled.
CREATE FUNCTION log_service_peer_require_audit() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF NOT EXISTS(SELECT 1 FROM log_service_source_changes WHERE source_transaction=NEW.source_transaction AND reference_table=NEW.entity_kind AND reference_value=NEW.entity_id) THEN
  RAISE EXCEPTION 'Peer mutation requires a successful source audit in the same transaction' USING ERRCODE='23514';
 END IF;
 RETURN NULL;
END $$;
CREATE CONSTRAINT TRIGGER log_service_peer_audit_coverage AFTER INSERT OR UPDATE ON log_service_peer_local_facts
 DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION log_service_peer_require_audit();

-- TRUNCATE has no row deltas and cannot participate in the peer protocol.
CREATE FUNCTION log_service_peer_no_truncate() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF EXISTS(SELECT 1 FROM log_service_peer_local_control WHERE singleton AND enabled) THEN
  RAISE EXCEPTION 'Peer-enabled business tables cannot be truncated' USING ERRCODE='42501';
 END IF;
 RETURN NULL;
END $$;

DO $$ DECLARE item text; BEGIN
 FOR item IN SELECT DISTINCT entity_kind FROM log_service_peer_field_policy LOOP
  IF to_regclass(format('%I.%I',current_schema(),item)) IS NOT NULL THEN
   EXECUTE format('CREATE TRIGGER log_service_peer_truncate BEFORE TRUNCATE ON %I FOR EACH STATEMENT EXECUTE FUNCTION log_service_peer_no_truncate()',item);
   EXECUTE format('CREATE TRIGGER log_service_peer_order BEFORE INSERT OR UPDATE OR DELETE ON %I FOR EACH STATEMENT EXECUTE FUNCTION log_service_peer_local_lock()',item);
   EXECUTE format('CREATE TRIGGER log_service_peer_capture BEFORE INSERT OR UPDATE OR DELETE ON %I FOR EACH ROW EXECUTE FUNCTION log_service_peer_local_capture()',item);
  END IF;
 END LOOP;
END $$;

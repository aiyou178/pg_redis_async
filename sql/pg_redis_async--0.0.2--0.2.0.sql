-- Additive ABI-2 migration. Seal and stop delivery before replacing the library.
-- Pending/dead receipts and dirty identities are retained; never retag a release.
SET LOCAL search_path=pg_catalog,redis_async,pg_temp;
LOCK TABLE redis_async.outbox_active,redis_async.receipt_terminal,redis_async.runtime IN ACCESS EXCLUSIVE MODE;
ALTER TABLE redis_async.database_control
 ADD COLUMN schema_abi integer NOT NULL DEFAULT 2,
 ADD COLUMN fence_started text NOT NULL DEFAULT lpad((extract(epoch FROM clock_timestamp())*1000000)::bigint::text,20,'0')||':'||gen_random_uuid()::text;
ALTER TABLE redis_async.target ADD COLUMN max_inflight_batches integer NOT NULL DEFAULT 1 CHECK(max_inflight_batches BETWEEN 1 AND 32 AND max_inflight_batches <= max_pool_size);
ALTER TABLE redis_async.target ADD COLUMN eviction_check text NOT NULL DEFAULT 'strict' CHECK(eviction_check IN ('strict','best_effort','disabled'));
ALTER TABLE redis_async.target ADD COLUMN fence_mode text NOT NULL DEFAULT 'strict_persistent' CHECK(fence_mode IN ('strict_persistent','auto_bootstrap_cache'));
ALTER TABLE redis_async.target ADD COLUMN connect_timeout_ms integer NOT NULL DEFAULT 2000 CHECK(connect_timeout_ms BETWEEN 50 AND 60000);
ALTER TABLE redis_async.target ADD COLUMN command_timeout_ms integer NOT NULL DEFAULT 2000 CHECK(command_timeout_ms BETWEEN 50 AND 60000);
ALTER TABLE redis_async.target ADD COLUMN projection_timeout_ms integer NOT NULL DEFAULT 100 CHECK(projection_timeout_ms BETWEEN 1 AND 5000);
ALTER TABLE redis_async.target ADD COLUMN max_event_attempts integer NOT NULL DEFAULT 10 CHECK(max_event_attempts BETWEEN 1 AND 1000);
ALTER TABLE redis_async.target ADD COLUMN batch_rows integer NOT NULL DEFAULT 128 CHECK(batch_rows BETWEEN 1 AND 1024);
ALTER TABLE redis_async.target ADD COLUMN batch_keys integer NOT NULL DEFAULT 32 CHECK(batch_keys BETWEEN 1 AND 128 AND batch_keys<=batch_rows);
ALTER TABLE redis_async.target ADD COLUMN noop_verify_fence boolean NOT NULL DEFAULT false;
ALTER TABLE redis_async.runtime ADD COLUMN resync_required boolean NOT NULL DEFAULT false;
ALTER TABLE redis_async.runtime ADD COLUMN cache_bootstrap text;
ALTER TABLE redis_async.runtime ADD COLUMN config_errors bigint NOT NULL DEFAULT 0;
ALTER TABLE redis_async.runtime ADD COLUMN total_applied bigint NOT NULL DEFAULT 0;
ALTER TABLE redis_async.runtime ADD COLUMN total_coalesced bigint NOT NULL DEFAULT 0;
ALTER TABLE redis_async.runtime ADD COLUMN total_batches bigint NOT NULL DEFAULT 0;
ALTER TABLE redis_async.runtime ADD COLUMN total_reconnects bigint NOT NULL DEFAULT 0;
ALTER TABLE redis_async.runtime ADD COLUMN metrics jsonb NOT NULL DEFAULT '{}';
ALTER TABLE redis_async.runtime SET(fillfactor=50,autovacuum_vacuum_scale_factor=0.02);
ALTER TABLE redis_async.outbox_active SET(fillfactor=70,autovacuum_vacuum_scale_factor=0.02,autovacuum_vacuum_threshold=1000);
DO $$
BEGIN
 IF EXISTS(SELECT FROM redis_async.projector_version v JOIN pg_proc p ON p.oid=to_regprocedure(v.signature) WHERE NOT EXISTS(SELECT FROM unnest(p.proconfig) c WHERE c LIKE 'search_path=%' AND c !~ '(\$user|pg_temp)')) THEN
  RAISE EXCEPTION 'registered projectors require a pinned search_path before upgrade'
   USING HINT='For every registered function, ALTER FUNCTION schema.function(text,jsonb) SET search_path = pg_catalog, trusted_schema. Exclude $user and pg_temp, then retry ALTER EXTENSION UPDATE.';
 END IF;
END
$$;
CREATE FUNCTION redis_async._upgrade_role_names(regrole[]) RETURNS text[] LANGUAGE sql SET search_path=pg_catalog AS $$ SELECT ARRAY(SELECT r.rolname::text FROM unnest($1) x JOIN pg_roles r ON r.oid=x::oid) $$;
ALTER TABLE redis_async.policy ALTER COLUMN roles TYPE text[] USING redis_async._upgrade_role_names(roles);
DROP FUNCTION redis_async._upgrade_role_names(regrole[]);
ALTER TABLE redis_async.projector_version ADD COLUMN digest_mode text NOT NULL DEFAULT 'none' CHECK(digest_mode IN ('none','canonical'));
DROP INDEX redis_async.identity_order;
CREATE INDEX identity_order ON redis_async.outbox_active(target,projector,logical_key,revision) WHERE state IN('pending','retry');
ALTER TABLE redis_async.outbox_active ALTER COLUMN db_bucket SET DEFAULT 0,ALTER COLUMN target_bucket SET DEFAULT 0;
CREATE TABLE redis_async.quota_policy (
  scope text PRIMARY KEY,
  active_rows bigint NOT NULL CHECK(active_rows>0),
  active_bytes bigint NOT NULL CHECK(active_bytes>0),
  terminal_rows bigint NOT NULL CHECK(terminal_rows>0),
  terminal_bytes bigint NOT NULL CHECK(terminal_bytes>=256),
  overflow text NOT NULL DEFAULT 'backpressure' CHECK(overflow IN ('backpressure','evict_oldest_applied','fail_open_resync')),
  minimum_retention interval NOT NULL DEFAULT interval '1 minute' CHECK(isfinite(minimum_retention) AND minimum_retention>=interval '0')
);
CREATE TABLE redis_async.terminal_partition_inserts (
 day date NOT NULL,
 target text NOT NULL,
 applied bigint NOT NULL DEFAULT 0 CHECK(applied>=0),
 retired bigint NOT NULL DEFAULT 0 CHECK(retired>=0),
 PRIMARY KEY(day,target)
) WITH(fillfactor=50);
CREATE TABLE redis_async.terminal_partition_deletes (
 day date NOT NULL,
 target text NOT NULL,
 writer integer NOT NULL CHECK(writer>0),
 applied bigint NOT NULL DEFAULT 0 CHECK(applied>=0),
 retired bigint NOT NULL DEFAULT 0 CHECK(retired>=0),
 PRIMARY KEY(day,target,writer)
) WITH(fillfactor=50);
CREATE TABLE redis_async.resync_state (
 target text PRIMARY KEY REFERENCES redis_async.target(name),
 since timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE TABLE redis_async.access_policy (
  role_name text PRIMARY KEY,
  read_all boolean NOT NULL DEFAULT false
);
CREATE TABLE redis_async.security_policy (
 singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
 authorization_mode text NOT NULL CHECK(authorization_mode IN ('session','effective')),
 receipt_privacy text NOT NULL CHECK(receipt_privacy IN ('unknown','error'))
);
CREATE TABLE redis_async.dirty_set (
 target text NOT NULL REFERENCES redis_async.target(name),
 projector text NOT NULL,
 logical_key text NOT NULL CHECK(octet_length(logical_key) BETWEEN 1 AND 1024),
 version text NOT NULL,
 revision bigint NOT NULL,
 policy uuid NOT NULL REFERENCES redis_async.policy(id),
 dirty_gen bigint NOT NULL DEFAULT 1,
 state text NOT NULL DEFAULT 'pending' CHECK(state IN ('pending','retry','dead')),
 created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 next_attempt_at timestamptz NOT NULL DEFAULT '-infinity',
 event_attempts integer NOT NULL DEFAULT 0,
 reason text,
 cost integer NOT NULL,
 PRIMARY KEY(target,projector,logical_key),
 FOREIGN KEY(projector,version) REFERENCES redis_async.projector_version(name,version)
) WITH(fillfactor=70,autovacuum_vacuum_scale_factor=0.02);
CREATE VIEW redis_async.terminal_partition_counts AS
 SELECT i.day,i.target,i.applied-coalesce(d.applied,0)::bigint applied,i.retired-coalesce(d.retired,0)::bigint retired
 FROM redis_async.terminal_partition_inserts i
 LEFT JOIN(SELECT day,target,sum(applied) applied,sum(retired) retired FROM redis_async.terminal_partition_deletes GROUP BY day,target)d USING(day,target);
DO $$
BEGIN
 IF EXISTS(SELECT FROM redis_async.budget GROUP BY scope HAVING sum(max_terminal_bytes)<256) THEN
  RAISE EXCEPTION 'terminal_bytes must be at least 256 before upgrade'
   USING HINT='Increase each affected scope with configure_limits under the previous SQL version, then retry ALTER EXTENSION UPDATE.';
 END IF;
END
$$;
INSERT INTO redis_async.quota_policy(scope,active_rows,active_bytes,terminal_rows,terminal_bytes) SELECT scope,sum(max_rows),sum(max_bytes),sum(max_terminal),sum(max_terminal_bytes) FROM redis_async.budget GROUP BY scope;
ALTER TABLE redis_async.receipt_terminal RENAME TO receipt_terminal_legacy;
ALTER INDEX redis_async.receipt_terminal_pkey RENAME TO receipt_terminal_legacy_pkey;
ALTER INDEX redis_async.expiry RENAME TO receipt_terminal_legacy_expiry;
ALTER INDEX redis_async.retained RENAME TO receipt_terminal_legacy_retained;
CREATE TABLE redis_async.receipt_terminal (
  target text NOT NULL,
  seq bigint NOT NULL,
  owner_role oid NOT NULL,
  state text NOT NULL CHECK (state IN ('applied', 'retired')),
  terminal_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  reason text,
  db_bucket integer NOT NULL DEFAULT 0,
  target_bucket integer NOT NULL DEFAULT 0,
  PRIMARY KEY (target, seq, terminal_at)
) PARTITION BY RANGE(terminal_at);
CREATE INDEX expiry ON redis_async.receipt_terminal(state,terminal_at);
CREATE INDEX retained ON redis_async.receipt_terminal(target,terminal_at);
DO $$
DECLARE d date;n text;
BEGIN
 FOR d IN SELECT DISTINCT (terminal_at AT TIME ZONE 'UTC')::date FROM redis_async.receipt_terminal_legacy LOOP
  n:='receipt_'||to_char(d,'YYYYMMDD');
  EXECUTE format('CREATE TABLE redis_async.%I PARTITION OF redis_async.receipt_terminal FOR VALUES FROM (%L) TO (%L)',n,d::text||' 00:00:00+00',(d+1)::text||' 00:00:00+00');
 END LOOP;
END
$$;
INSERT INTO redis_async.receipt_terminal SELECT * FROM redis_async.receipt_terminal_legacy;
INSERT INTO redis_async.terminal_partition_inserts SELECT (terminal_at AT TIME ZONE 'UTC')::date,target,count(*) FILTER(WHERE state='applied'),count(*) FILTER(WHERE state='retired') FROM redis_async.receipt_terminal GROUP BY 1,2;
DROP TABLE redis_async.receipt_terminal_legacy;
DROP TABLE redis_async.budget;
CREATE OR REPLACE FUNCTION redis_async._track(text,bigint) RETURNS void LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE AS 'MODULE_PATHNAME','track_wrapper';
CREATE OR REPLACE FUNCTION redis_async._local() RETURNS jsonb LANGUAGE C VOLATILE PARALLEL UNSAFE AS 'MODULE_PATHNAME','local_tickets_wrapper';
CREATE OR REPLACE FUNCTION redis_async._compile(text) RETURNS jsonb LANGUAGE C STRICT AS 'MODULE_PATHNAME','compile_script_wrapper';
CREATE OR REPLACE FUNCTION redis_async._in_flight(integer) RETURNS boolean LANGUAGE C STRICT VOLATILE AS 'MODULE_PATHNAME','in_flight_wrapper';
CREATE OR REPLACE FUNCTION redis_async._monotonic_ms() RETURNS bigint LANGUAGE C VOLATILE AS 'MODULE_PATHNAME','monotonic_ms_wrapper';
CREATE OR REPLACE FUNCTION redis_async._worker_clock() RETURNS jsonb LANGUAGE C VOLATILE AS 'MODULE_PATHNAME','worker_clock_wrapper';
CREATE OR REPLACE FUNCTION redis_async._quota_ready(text) RETURNS boolean LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE AS 'MODULE_PATHNAME','quota_ready_wrapper';
CREATE OR REPLACE FUNCTION redis_async._quota_seed(text,bigint,bigint,bigint,bigint,bigint,bigint) RETURNS void LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE AS 'MODULE_PATHNAME','quota_seed_wrapper';
CREATE OR REPLACE FUNCTION redis_async._quota_reserve(text,bigint,bigint,bigint) RETURNS boolean LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE AS 'MODULE_PATHNAME','quota_reserve_wrapper';
CREATE OR REPLACE FUNCTION redis_async._quota_release(text,bigint,bigint,bigint) RETURNS void LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE AS 'MODULE_PATHNAME','quota_release_wrapper';
CREATE OR REPLACE FUNCTION redis_async._quota_limits(text,bigint,bigint,bigint) RETURNS void LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE AS 'MODULE_PATHNAME','quota_limits_wrapper';
CREATE OR REPLACE FUNCTION redis_async._quota_usage(text) RETURNS jsonb LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE AS 'MODULE_PATHNAME','quota_usage_wrapper';
CREATE OR REPLACE FUNCTION redis_async._wait_generation() RETURNS bigint LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE AS 'MODULE_PATHNAME','wait_generation_wrapper';
CREATE OR REPLACE FUNCTION redis_async._wait_change(bigint,integer) RETURNS void LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE AS 'MODULE_PATHNAME','wait_change_wrapper';
CREATE OR REPLACE FUNCTION redis_async._caller_role() RETURNS oid LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE AS 'MODULE_PATHNAME','caller_role_wrapper';
CREATE OR REPLACE FUNCTION redis_async._quota_state(text,bigint,bigint,bigint,bigint,bigint) RETURNS void LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE AS 'MODULE_PATHNAME','quota_state_wrapper';
CREATE OR REPLACE FUNCTION redis_async._quota_seed_states(text,bigint,bigint,bigint,bigint,bigint) RETURNS void LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE AS 'MODULE_PATHNAME','quota_seed_states_wrapper';
CREATE OR REPLACE FUNCTION redis_async._quota_clean(text,bigint) RETURNS void LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE AS 'MODULE_PATHNAME','quota_clean_wrapper';
CREATE OR REPLACE FUNCTION redis_async._quota_publish(text) RETURNS void LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE AS 'MODULE_PATHNAME','quota_publish_wrapper';
CREATE OR REPLACE FUNCTION redis_async._quota_unreserve(text,bigint,bigint,bigint) RETURNS void LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE AS 'MODULE_PATHNAME','quota_unreserve_wrapper';
CREATE OR REPLACE FUNCTION redis_async._quota_scope_created(text) RETURNS void LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE AS 'MODULE_PATHNAME','quota_scope_created_wrapper';
CREATE OR REPLACE FUNCTION redis_async._ledger_slot() RETURNS integer LANGUAGE C STABLE PARALLEL UNSAFE AS 'MODULE_PATHNAME','ledger_slot_wrapper';
CREATE OR REPLACE FUNCTION redis_async._shared_capacity() RETURNS jsonb LANGUAGE C VOLATILE PARALLEL UNSAFE AS 'MODULE_PATHNAME','shared_capacity_wrapper';
CREATE INDEX dirty_ready ON redis_async.dirty_set(target,next_attempt_at) WHERE state IN ('pending','retry');
CREATE VIEW redis_async.dead_letter_detail AS
 SELECT target,seq,projector,version,revision,logical_key,event_attempts,total_attempts,reason AS error_subcode,created_at FROM redis_async.outbox_active WHERE state='dead';
CREATE VIEW redis_async.dirty_dead_letter AS SELECT * FROM redis_async.dirty_set WHERE state='dead';

SET LOCAL search_path=pg_catalog,redis_async,pg_temp;
CREATE OR REPLACE FUNCTION redis_async._actor() RETURNS oid LANGUAGE plpgsql STABLE SET search_path=pg_catalog,redis_async,pg_temp AS $$
#variable_conflict use_column
BEGIN
 IF coalesce((SELECT authorization_mode FROM security_policy),'session')='effective' THEN RETURN _caller_role();END IF;
 RETURN SESSION_USER::regrole::oid;
END
$$;
CREATE OR REPLACE FUNCTION redis_async._projector_digest(f oid) RETURNS text LANGUAGE sql STABLE SET search_path=pg_catalog AS $$
 SELECT encode(sha256(convert_to(jsonb_build_object('body',prosrc,'binary',probin,'language',(SELECT lanname FROM pg_language WHERE oid=prolang),'config',proconfig,'arguments',pg_get_function_identity_arguments(oid),'result',pg_get_function_result(oid),'stable',provolatile,'definer',prosecdef)::text,'UTF8')),'hex') FROM pg_proc WHERE oid=$1
$$;
CREATE OR REPLACE FUNCTION redis_async._limits(s text) RETURNS SETOF redis_async.quota_policy LANGUAGE sql STABLE SET search_path=pg_catalog,redis_async,pg_temp AS $$
 SELECT * FROM quota_policy WHERE scope=s
 UNION ALL SELECT s,CASE WHEN s='' THEN 262144 ELSE 65536 END,CASE WHEN s='' THEN 402653184 ELSE 100663296 END,CASE WHEN s='' THEN 1048576 ELSE 262144 END,CASE WHEN s='' THEN 268435456 ELSE 67108864 END,'backpressure',interval '1 minute' WHERE NOT EXISTS(SELECT FROM quota_policy WHERE scope=s)
$$;
CREATE OR REPLACE FUNCTION redis_async._quota_init(scp text DEFAULT NULL) RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,redis_async,pg_temp AS $$
#variable_conflict use_column
DECLARE s text; q quota_policy; n bigint; b bigint; t bigint; states record;totals jsonb;unready text[];all_scopes boolean;
BEGIN
 IF _quota_ready('') AND (scp IS NULL OR _quota_ready(scp)) THEN RETURN;END IF;
 IF current_setting('transaction_isolation')<>'read committed' THEN RAISE EXCEPTION 'initialize shared quota in READ COMMITTED before using a fixed-snapshot transaction' USING ERRCODE='55000';END IF;
 -- Every mutating entry point passes this gate before changing a queue row.
 -- Publish committed reconstruction immediately, independently of the caller's
 -- transaction; the session lock is released here, never held until COMMIT.
 PERFORM pg_advisory_lock(1970651253,0);
 BEGIN
 SELECT array_agg(name) INTO unready FROM target WHERE NOT _quota_ready(name);
 all_scopes:=NOT _quota_ready('');
 WITH rows AS(
  SELECT target,cost,state,1::bigint active,1::bigint receipt,0::bigint dirty,1::bigint weight FROM outbox_active WHERE all_scopes OR target=ANY(unready)
  UNION ALL SELECT target,cost,state,1,0,1,1 FROM dirty_set WHERE all_scopes OR target=ANY(unready)
  UNION ALL SELECT target,0,'applied',0,applied,0,applied FROM terminal_partition_counts WHERE all_scopes OR target=ANY(unready)
  UNION ALL SELECT target,0,'retired',0,retired,0,retired FROM terminal_partition_counts WHERE all_scopes OR target=ANY(unready)),
 grouped AS(SELECT coalesce(target,'') scope,sum(active) n,sum(cost) b,sum(receipt) t,coalesce(sum(weight) FILTER(WHERE state='retry'),0) retry,coalesce(sum(weight) FILTER(WHERE state='dead'),0) dead,coalesce(sum(weight) FILTER(WHERE state='applied'),0) applied,coalesce(sum(weight) FILTER(WHERE state='retired'),0) retired,sum(dirty) dirty FROM rows GROUP BY GROUPING SETS((target),()))
 SELECT jsonb_object_agg(scope,to_jsonb(g)) INTO totals FROM grouped g;
 FOR s IN SELECT scope FROM(SELECT name scope,0 priority FROM target UNION ALL SELECT '',1) x ORDER BY priority,scope LOOP
  IF _quota_ready(s) THEN CONTINUE;END IF;
  SELECT coalesce((totals->s->>'n')::bigint,0),coalesce((totals->s->>'b')::bigint,0),coalesce((totals->s->>'t')::bigint,0) INTO n,b,t;
  SELECT coalesce((totals->s->>'retry')::bigint,0) retry,coalesce((totals->s->>'dead')::bigint,0) dead,coalesce((totals->s->>'applied')::bigint,0) applied,coalesce((totals->s->>'retired')::bigint,0) retired,coalesce((totals->s->>'dirty')::bigint,0) dirty INTO states;
  SELECT * INTO q FROM _limits(s);
  PERFORM _quota_seed(s,n,b,t,q.active_rows,q.active_bytes,least(q.terminal_rows,q.terminal_bytes/256));
  PERFORM _quota_seed_states(s,states.retry,states.dead,states.applied,states.retired,states.dirty);
  PERFORM _quota_publish(s);
 END LOOP;
 EXCEPTION WHEN query_canceled OR assert_failure OR OTHERS THEN
  PERFORM pg_advisory_unlock(1970651253,0);RAISE;
 END;
 PERFORM pg_advisory_unlock(1970651253,0);
END
$$;
CREATE OR REPLACE FUNCTION redis_async._admission(t text,p text,who oid) RETURNS redis_async.projector LANGUAGE plpgsql SET search_path=pg_catalog,redis_async,pg_temp AS $$
#variable_conflict use_column
DECLARE v redis_async.projector;
BEGIN
 PERFORM FROM target WHERE name=t AND NOT retired FOR KEY SHARE;
 IF NOT FOUND THEN RAISE EXCEPTION 'unknown or retired target';END IF;
 SELECT a.* INTO v FROM projector a JOIN policy z ON z.id=a.policy WHERE a.name=p AND a.version IS NOT NULL AND t=ANY(z.targets) AND EXISTS(SELECT FROM pg_roles r WHERE r.rolname=ANY(z.roles) AND pg_has_role(who,r.oid,'USAGE')) FOR SHARE OF a;
 IF NOT FOUND THEN RAISE EXCEPTION 'projector or target not authorized' USING ERRCODE='42501';END IF;RETURN v;
END
$$;
CREATE OR REPLACE FUNCTION redis_async._admit(t text,n bigint,b bigint,r bigint) RETURNS boolean LANGUAGE plpgsql SET search_path=pg_catalog,redis_async,pg_temp AS $$
#variable_conflict use_column
DECLARE db_ok boolean; target_ok boolean; q quota_policy; dbq quota_policy; trimmed integer; trim_budget integer;
BEGIN
 SELECT * INTO q FROM _limits(t);SELECT * INTO dbq FROM _limits('');
 db_ok:=_quota_reserve('',n,b,r);
 IF db_ok THEN target_ok:=_quota_reserve(t,n,b,r);END IF;
 IF db_ok AND target_ok THEN RETURN true;END IF;
 IF db_ok THEN PERFORM _quota_unreserve('',n,b,r);END IF;
 IF r>0 AND (q.overflow='evict_oldest_applied' OR dbq.overflow='evict_oldest_applied') THEN
  trim_budget:=least(greatest(r,64),1000)::integer;
  trimmed:=_trim_applied(t,trim_budget);
  db_ok:=_quota_reserve('',n,b,r);target_ok:=false;
  IF db_ok THEN target_ok:=_quota_reserve(t,n,b,r);END IF;
  IF db_ok AND target_ok THEN RETURN true;END IF;
  IF db_ok THEN PERFORM _quota_unreserve('',n,b,r);END IF;
  -- Only explicit database eviction authorizes cross-target reclamation.
  -- Keep the combined local/fallback work under one bounded admission budget.
  IF NOT db_ok AND dbq.overflow='evict_oldest_applied' AND trimmed<trim_budget THEN
   PERFORM _trim_applied(NULL,trim_budget-trimmed);
   db_ok:=_quota_reserve('',n,b,r);target_ok:=false;
   IF db_ok THEN target_ok:=_quota_reserve(t,n,b,r);END IF;
   IF db_ok AND target_ok THEN RETURN true;END IF;
   IF db_ok THEN PERFORM _quota_unreserve('',n,b,r);END IF;
  END IF;
 END IF;
 IF q.overflow='fail_open_resync' OR dbq.overflow='fail_open_resync' THEN
  INSERT INTO resync_state(target) SELECT t WHERE NOT EXISTS(SELECT FROM runtime WHERE target=t AND resync_required) AND NOT EXISTS(SELECT FROM resync_state WHERE target=t) ON CONFLICT DO NOTHING;
  PERFORM _track('@control',0); RETURN false;
 END IF;
 RAISE EXCEPTION 'queue capacity exhausted' USING ERRCODE='53000';
END
$$;
CREATE OR REPLACE FUNCTION redis_async.mark_dirty_batch(target text,projector text,logical_keys text[]) RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,redis_async,pg_temp AS $$
#variable_conflict use_column
DECLARE p redis_async.projector; n bigint; b bigint; added text[];
BEGIN
 IF coalesce(cardinality($3),0) NOT BETWEEN 1 AND 1024 OR array_ndims($3)<>1 OR EXISTS(SELECT FROM unnest($3) k WHERE k IS NULL OR octet_length(k) NOT BETWEEN 1 AND 1024) THEN RAISE EXCEPTION 'expected 1..1024 valid keys';END IF;
 SELECT * INTO p FROM _admission($1,$2,_actor());PERFORM _quota_init($1);
 LOCK TABLE outbox_active,dirty_set IN ROW EXCLUSIVE MODE;
 -- Canonical key order prevents hot-key batch upsert AB-BA deadlocks.
 WITH changed AS(INSERT INTO dirty_set(target,projector,logical_key,version,revision,policy,cost)
 SELECT $1,$2,k,p.version,p.revision,p.policy,512+octet_length(k) FROM (SELECT DISTINCT unnest($3) k) x ORDER BY k
 ON CONFLICT(target,projector,logical_key) DO UPDATE SET dirty_gen=dirty_set.dirty_gen+1,version=excluded.version,revision=excluded.revision,policy=excluded.policy,state='pending',event_attempts=0,next_attempt_at='-infinity',reason=NULL
 RETURNING logical_key,cost,(xmax=0) inserted)
 SELECT count(*) FILTER(WHERE inserted),coalesce(sum(cost) FILTER(WHERE inserted),0),array_agg(logical_key) FILTER(WHERE inserted) INTO n,b,added FROM changed;
 IF n>0 THEN IF NOT _admit($1,n,b,0) THEN DELETE FROM dirty_set WHERE target=$1 AND projector=$2 AND logical_key=ANY(added); END IF;END IF;
 PERFORM _track($1,0);
END
$$;
CREATE OR REPLACE FUNCTION redis_async.mark_dirty(target text,projector text,logical_key text) RETURNS void LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog,redis_async,pg_temp AS $$ SELECT mark_dirty_batch($1,$2,ARRAY[$3]) $$;
CREATE OR REPLACE FUNCTION redis_async.set_target_options(target text,options jsonb) RETURNS redis_async.control_token LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,redis_async,pg_temp AS $$
#variable_conflict use_column
DECLARE k text;v jsonb;
BEGIN
 IF $1 IS NULL OR $2 IS NULL OR jsonb_typeof($2)<>'object' OR $2='{}'::jsonb THEN RAISE EXCEPTION 'options must be a nonempty object';END IF;
 PERFORM FROM database_control FOR UPDATE;
 IF $2 ? 'fence_mode' AND EXISTS(SELECT FROM redis_async.target WHERE name=$1 AND fence_mode<>$2->>'fence_mode') THEN PERFORM _paused($1);END IF;
 FOR k,v IN SELECT * FROM jsonb_each($2) ORDER BY key LOOP
  IF k NOT IN ('max_inflight_batches','eviction_check','fence_mode','connect_timeout_ms','command_timeout_ms','projection_timeout_ms','max_event_attempts','batch_rows','batch_keys','noop_verify_fence') OR v='null'::jsonb THEN RAISE EXCEPTION 'unknown or null target option';END IF;
  EXECUTE format('UPDATE redis_async.target SET %I=($1->>%L)::%s WHERE name=$2 AND NOT retired',k,k,CASE WHEN k IN ('eviction_check','fence_mode') THEN 'text' WHEN k='noop_verify_fence' THEN 'boolean' ELSE 'integer' END) USING $2,$1;
  IF NOT EXISTS(SELECT FROM redis_async.target WHERE name=$1 AND NOT retired) THEN RAISE EXCEPTION 'unknown or retired target';END IF;
 END LOOP;
 RETURN _control($1,'options');
END
$$;
CREATE OR REPLACE FUNCTION redis_async.set_overflow_policy(target text,policy text,minimum_retention interval DEFAULT interval '1 minute') RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,redis_async,pg_temp AS $$
#variable_conflict use_column
DECLARE q quota_policy;
BEGIN
 IF $2 IS NULL OR $2 NOT IN ('backpressure','evict_oldest_applied','fail_open_resync') OR $3 IS NULL OR NOT isfinite($3) OR $3<interval '0' OR extract(year FROM $3)<>0 OR extract(month FROM $3)<>0 THEN RAISE EXCEPTION 'invalid overflow policy';END IF;
 PERFORM FROM database_control FOR UPDATE;
 IF $1 IS NOT NULL AND NOT EXISTS(SELECT FROM redis_async.target WHERE name=$1 AND NOT retired) THEN RAISE EXCEPTION 'unknown target';END IF;
 SELECT * INTO q FROM _limits(coalesce($1,''));
 INSERT INTO quota_policy VALUES(q.scope,q.active_rows,q.active_bytes,q.terminal_rows,q.terminal_bytes,$2,make_interval(secs=>extract(epoch FROM $3)::double precision)) ON CONFLICT(scope) DO UPDATE SET overflow=excluded.overflow,minimum_retention=excluded.minimum_retention;
 PERFORM _track('@control',0);
END
$$;
CREATE OR REPLACE FUNCTION redis_async.acknowledge_resync(target text) RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,redis_async,pg_temp AS $$
#variable_conflict use_column
BEGIN
 PERFORM _paused($1);DELETE FROM resync_state WHERE target=$1;UPDATE runtime SET resync_required=false,error_code=NULL WHERE runtime.target=$1;PERFORM _track('@control',0);
END
$$;
CREATE OR REPLACE FUNCTION redis_async.set_security_policy(authorization_mode text DEFAULT 'session',receipt_privacy text DEFAULT 'unknown') RETURNS void LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog,redis_async,pg_temp AS $$
 INSERT INTO security_policy VALUES(true,$1,$2) ON CONFLICT(singleton) DO UPDATE SET authorization_mode=excluded.authorization_mode,receipt_privacy=excluded.receipt_privacy;
 SELECT _track('@control',0)
$$;
CREATE OR REPLACE FUNCTION redis_async.grant_receipt_reader(role_name text,enabled boolean DEFAULT true) RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,redis_async,pg_temp AS $$
#variable_conflict use_column
BEGIN
 IF NOT EXISTS(SELECT FROM pg_roles WHERE rolname=$1) OR $2 IS NULL THEN RAISE EXCEPTION 'invalid reader role';END IF;
 INSERT INTO access_policy VALUES($1,$2) ON CONFLICT(role_name) DO UPDATE SET read_all=excluded.read_all;
END
$$;
CREATE OR REPLACE FUNCTION redis_async.set_projector_guard(name text,version text,mode text) RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,redis_async,pg_temp AS $$
#variable_conflict use_column
BEGIN
 IF $3 IS NULL OR $3 NOT IN ('none','canonical') THEN RAISE EXCEPTION 'invalid guard mode';END IF;
 UPDATE projector_version SET digest_mode=$3,digest=_projector_digest(to_regprocedure(signature)) WHERE projector_version.name=$1 AND projector_version.version=$2;
 IF NOT FOUND THEN RAISE EXCEPTION 'unknown projector version';END IF;PERFORM _track('@control',0);
END
$$;

-- Statement transition tables aggregate actual changes, including partitioned
-- parent writes. One ledger update and two atomic state deltas per target/day,
-- never one ledger UPDATE for every receipt in a 10,000-row cleanup statement.
-- Insert and deletion streams have independent rows: an open business eviction
-- transaction cannot hold the ledger row used by the sender's same-target ACK.
CREATE OR REPLACE FUNCTION redis_async._account_insert() RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog,redis_async,pg_temp AS $$
#variable_conflict use_column
DECLARE a record;
BEGIN
 FOR a IN SELECT target,count(*) FILTER(WHERE state='retry')::bigint r,count(*) FILTER(WHERE state='dead')::bigint d,count(*) FILTER(WHERE state='applied')::bigint a,count(*) FILTER(WHERE state='retired')::bigint x,count(*)::bigint n FROM new_rows GROUP BY target ORDER BY target LOOP
  PERFORM _quota_state('',a.r,a.d,a.a,a.x,CASE WHEN TG_TABLE_NAME='dirty_set' THEN a.n ELSE 0 END);
  PERFORM _quota_state(a.target,a.r,a.d,a.a,a.x,CASE WHEN TG_TABLE_NAME='dirty_set' THEN a.n ELSE 0 END);
 END LOOP;
 IF TG_TABLE_NAME='receipt_terminal' THEN
  INSERT INTO terminal_partition_inserts(day,target,applied,retired)
  SELECT (terminal_at AT TIME ZONE 'UTC')::date,target,count(*) FILTER(WHERE state='applied'),count(*) FILTER(WHERE state='retired') FROM new_rows GROUP BY 1,2 ORDER BY 1,2
  ON CONFLICT(day,target) DO UPDATE SET applied=terminal_partition_inserts.applied+excluded.applied,retired=terminal_partition_inserts.retired+excluded.retired;
 END IF;RETURN NULL;
END
$$;
CREATE OR REPLACE FUNCTION redis_async._account_delete() RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog,redis_async,pg_temp AS $$
#variable_conflict use_column
DECLARE a record;
BEGIN
 FOR a IN SELECT target,count(*) FILTER(WHERE state='retry')::bigint r,count(*) FILTER(WHERE state='dead')::bigint d,count(*) FILTER(WHERE state='applied')::bigint a,count(*) FILTER(WHERE state='retired')::bigint x,count(*)::bigint n FROM old_rows GROUP BY target ORDER BY target LOOP
  PERFORM _quota_state('',-a.r,-a.d,-a.a,-a.x,CASE WHEN TG_TABLE_NAME='dirty_set' THEN -a.n ELSE 0 END);
  PERFORM _quota_state(a.target,-a.r,-a.d,-a.a,-a.x,CASE WHEN TG_TABLE_NAME='dirty_set' THEN -a.n ELSE 0 END);
 END LOOP;
 IF TG_TABLE_NAME='receipt_terminal' THEN
  INSERT INTO terminal_partition_deletes(day,target,writer,applied,retired)
  SELECT (terminal_at AT TIME ZONE 'UTC')::date,target,_ledger_slot(),count(*) FILTER(WHERE state='applied'),count(*) FILTER(WHERE state='retired') FROM old_rows GROUP BY 1,2 ORDER BY 1,2
  ON CONFLICT(day,target,writer) DO UPDATE SET applied=terminal_partition_deletes.applied+excluded.applied,retired=terminal_partition_deletes.retired+excluded.retired;
 END IF;RETURN NULL;
END
$$;
CREATE OR REPLACE FUNCTION redis_async._account_update() RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog,redis_async,pg_temp AS $$
#variable_conflict use_column
DECLARE a record;
BEGIN
 FOR a IN WITH changes AS(SELECT target,state,1::bigint n FROM new_rows UNION ALL SELECT target,state,-1::bigint n FROM old_rows)
 SELECT target,coalesce(sum(n) FILTER(WHERE state='retry'),0)::bigint r,coalesce(sum(n) FILTER(WHERE state='dead'),0)::bigint d,coalesce(sum(n) FILTER(WHERE state='applied'),0)::bigint a,coalesce(sum(n) FILTER(WHERE state='retired'),0)::bigint x FROM changes GROUP BY target ORDER BY target LOOP
  PERFORM _quota_state('',a.r,a.d,a.a,a.x,0);PERFORM _quota_state(a.target,a.r,a.d,a.a,a.x,0);
 END LOOP;
 IF TG_TABLE_NAME='receipt_terminal' THEN
  FOR a IN WITH changes AS(SELECT terminal_at,target,state,1::bigint n FROM new_rows UNION ALL SELECT terminal_at,target,state,-1::bigint n FROM old_rows)
  SELECT (terminal_at AT TIME ZONE 'UTC')::date day,target,coalesce(sum(n) FILTER(WHERE state='applied'),0)::bigint a,coalesce(sum(n) FILTER(WHERE state='retired'),0)::bigint r FROM changes GROUP BY 1,2 ORDER BY 1,2 LOOP
   IF a.a>0 OR a.r>0 THEN
    INSERT INTO terminal_partition_inserts(day,target,applied,retired) VALUES(a.day,a.target,greatest(a.a,0),greatest(a.r,0)) ON CONFLICT(day,target) DO UPDATE SET applied=terminal_partition_inserts.applied+excluded.applied,retired=terminal_partition_inserts.retired+excluded.retired;
   END IF;
   IF a.a<0 OR a.r<0 THEN
    INSERT INTO terminal_partition_deletes(day,target,writer,applied,retired) VALUES(a.day,a.target,_ledger_slot(),greatest(-a.a,0),greatest(-a.r,0)) ON CONFLICT(day,target,writer) DO UPDATE SET applied=terminal_partition_deletes.applied+excluded.applied,retired=terminal_partition_deletes.retired+excluded.retired;
   END IF;
  END LOOP;
 END IF;RETURN NULL;
END
$$;
CREATE TRIGGER account_outbox_active_insert AFTER INSERT ON redis_async.outbox_active REFERENCING NEW TABLE AS new_rows FOR EACH STATEMENT EXECUTE FUNCTION redis_async._account_insert();
CREATE TRIGGER account_outbox_active_delete AFTER DELETE ON redis_async.outbox_active REFERENCING OLD TABLE AS old_rows FOR EACH STATEMENT EXECUTE FUNCTION redis_async._account_delete();
CREATE TRIGGER account_outbox_active_update AFTER UPDATE ON redis_async.outbox_active REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows FOR EACH STATEMENT EXECUTE FUNCTION redis_async._account_update();
CREATE TRIGGER account_dirty_set_insert AFTER INSERT ON redis_async.dirty_set REFERENCING NEW TABLE AS new_rows FOR EACH STATEMENT EXECUTE FUNCTION redis_async._account_insert();
CREATE TRIGGER account_dirty_set_delete AFTER DELETE ON redis_async.dirty_set REFERENCING OLD TABLE AS old_rows FOR EACH STATEMENT EXECUTE FUNCTION redis_async._account_delete();
CREATE TRIGGER account_dirty_set_update AFTER UPDATE ON redis_async.dirty_set REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows FOR EACH STATEMENT EXECUTE FUNCTION redis_async._account_update();
CREATE TRIGGER account_receipt_terminal_insert AFTER INSERT ON redis_async.receipt_terminal REFERENCING NEW TABLE AS new_rows FOR EACH STATEMENT EXECUTE FUNCTION redis_async._account_insert();
CREATE TRIGGER account_receipt_terminal_delete AFTER DELETE ON redis_async.receipt_terminal REFERENCING OLD TABLE AS old_rows FOR EACH STATEMENT EXECUTE FUNCTION redis_async._account_delete();
CREATE TRIGGER account_receipt_terminal_update AFTER UPDATE ON redis_async.receipt_terminal REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows FOR EACH STATEMENT EXECUTE FUNCTION redis_async._account_update();

SET LOCAL search_path = pg_catalog, redis_async, pg_temp;

CREATE OR REPLACE FUNCTION redis_async.configure_target (name text, redis_host text, redis_port int DEFAULT 6379, redis_db int DEFAULT 0, tls_mode text DEFAULT 'verify_full', tls_server_name text DEFAULT NULL, ca_ref text DEFAULT NULL, credentials_ref text DEFAULT NULL)
  RETURNS void
  LANGUAGE plpgsql
  SECURITY DEFINER
  SET search_path = pg_catalog, redis_async, pg_temp
  AS $$
#variable_conflict use_column
DECLARE
  t redis_async.target;
BEGIN
  PERFORM
    _track ('@control', 0);
  PERFORM
  FROM
    database_control
  FOR UPDATE;
  SELECT
    *
  INTO
    t
  FROM
    target a
  WHERE
    a.name = $1;
  IF FOUND THEN
    IF t.retired OR ROW (t.host,
      t.port,
      t.db,
      t.tls,
      t.server_name,
      t.ca,
      t.cred) IS DISTINCT FROM ROW (lower($2),
    $3,
    $4,
    $5,
    coalesce($6, lower($2)),
    $7,
    $8) THEN
      RAISE EXCEPTION 'target name already bound; use rotation or a new target';
    END IF;
    RETURN;
  END IF;
  PERFORM _quota_init();
  INSERT INTO target (name, host, port, db, tls, server_name, ca, cred)
    VALUES ($1, lower($2), $3, $4, $5, coalesce($6, lower($2)), $7, $8);
  PERFORM _quota_scope_created($1);
  PERFORM _quota_init($1);
END
$$;

CREATE OR REPLACE FUNCTION redis_async._control(t text,a text) RETURNS redis_async.control_token LANGUAGE plpgsql SET search_path=pg_catalog,redis_async,pg_temp AS $$
#variable_conflict use_column
DECLARE d database_control; g bigint; offline boolean;
BEGIN
 PERFORM _track(CASE WHEN a='start' THEN '@start' ELSE '@control' END,0);
 SELECT * INTO d FROM database_control FOR UPDATE;
 offline:=NOT EXISTS(SELECT FROM pg_locks WHERE locktype='advisory' AND database=_database_oid() AND classid=1970651250::oid AND objid=0 AND objsubid=2 AND granted);
 IF t IS NULL THEN
  IF a='enable' AND d.desired='stopped' THEN RAISE EXCEPTION 'use request_worker_start';END IF;
  UPDATE database_control SET desired=CASE a WHEN 'stop' THEN 'stopped' WHEN 'pause' THEN 'paused' ELSE 'active' END,generation=generation+1 RETURNING generation INTO g;
  UPDATE runtime SET sealed=CASE WHEN a IN ('stop','pause') AND writer_epoch=sealed_epoch AND (sealed=generation OR offline) THEN generation+1 ELSE sealed END,generation=generation+1,retry_at=NULL WHERE slot IS NOT NULL;
  IF a IN ('stop','pause') AND NOT EXISTS(SELECT FROM runtime WHERE sealed<>generation) THEN UPDATE database_control SET sealed=g;END IF;
 ELSE
  UPDATE runtime SET sealed=CASE WHEN a<>'enable' AND writer_epoch=sealed_epoch AND (sealed=generation OR offline) AND (NOT enabled OR a='pause') THEN generation+1 ELSE sealed END, enabled=CASE a WHEN 'enable' THEN true WHEN 'pause' THEN false ELSE enabled END,generation=generation+1,retry_at=NULL WHERE target=t AND slot IS NOT NULL RETURNING generation INTO g;
  IF NOT FOUND THEN RAISE EXCEPTION 'unknown or retired target';END IF;
 END IF;
 RETURN ROW(d.instance,_database_oid(),t,g,a)::control_token;
END
$$;

CREATE OR REPLACE FUNCTION redis_async.set_enabled (target text, enabled boolean)
  RETURNS redis_async.control_token
  LANGUAGE sql
  STRICT
  SECURITY DEFINER
  SET search_path = pg_catalog, redis_async, pg_temp
  AS $$
  SELECT
    _control ($1, CASE WHEN $2 THEN
        'enable'
      ELSE
        'pause'
      END)
$$;

CREATE OR REPLACE FUNCTION redis_async.set_database_delivery (enabled boolean)
  RETURNS redis_async.control_token
  LANGUAGE sql
  STRICT
  SECURITY DEFINER
  SET search_path = pg_catalog, redis_async, pg_temp
  AS $$
  SELECT
    _control (NULL, CASE WHEN $1 THEN
        'enable'
      ELSE
        'pause'
      END)
$$;

CREATE OR REPLACE FUNCTION redis_async.request_worker_start ()
  RETURNS redis_async.control_token
  LANGUAGE sql
  SECURITY DEFINER
  SET search_path = pg_catalog, redis_async, pg_temp
  AS $$
  SELECT
    _control (NULL, 'start')
$$;

CREATE OR REPLACE FUNCTION redis_async.request_worker_stop ()
  RETURNS redis_async.control_token
  LANGUAGE sql
  SECURITY DEFINER
  SET search_path = pg_catalog, redis_async, pg_temp
  AS $$
  SELECT
    _control (NULL, 'stop')
$$;

CREATE OR REPLACE FUNCTION redis_async.rotate_target_security (target text, credentials_ref text, ca_ref text)
  RETURNS redis_async.control_token
  LANGUAGE plpgsql
  SECURITY DEFINER
  SET search_path = pg_catalog, redis_async, pg_temp
  AS $$
#variable_conflict use_column
DECLARE
  c control_token;
BEGIN
  IF $1 IS NULL THEN
    RAISE EXCEPTION 'target required';
  END IF;
  c := _control ($1, 'rotate');
  UPDATE
    target t
  SET
    cred = $2,
    ca = $3
  WHERE
    t.name = $1;
  RETURN c;
END
$$;

CREATE OR REPLACE FUNCTION redis_async.reload_credentials ()
  RETURNS bigint
  LANGUAGE plpgsql
  SECURITY DEFINER
  SET search_path = pg_catalog, redis_async, pg_temp
  AS $$
#variable_conflict use_column
DECLARE
  g bigint;
BEGIN
  PERFORM
    _track ('@control', 0);
  UPDATE
    database_control
  SET
    reload_generation = reload_generation + 1
  RETURNING
    reload_generation
  INTO
    g;
  RETURN g;
END
$$;

-- Pool bounds are mutable settings, separate from immutable endpoint identity.
CREATE OR REPLACE FUNCTION redis_async.set_target_pool (target text, min_pool_size integer, max_pool_size integer)
  RETURNS redis_async.control_token
  LANGUAGE plpgsql
  SECURITY DEFINER
  SET search_path = pg_catalog, redis_async, pg_temp
  AS $$
#variable_conflict use_column
DECLARE
  t redis_async.target;
  d database_control;
BEGIN
  IF $1 IS NULL OR $2 IS NULL OR $3 IS NULL OR $2 < 0 OR $3 NOT BETWEEN 1 AND 32 OR $2 > $3 THEN
    RAISE EXCEPTION 'pool bounds require 0 <= min <= max <= 32 and max >= 1';
  END IF;
  PERFORM _track ('@control', 0);
  SELECT * INTO d FROM database_control FOR UPDATE;
  SELECT * INTO t FROM redis_async.target a WHERE a.name=$1 AND NOT a.retired;
  IF NOT FOUND THEN RAISE EXCEPTION 'unknown or retired target'; END IF;
  IF t.min_pool_size=$2 AND t.max_pool_size=$3 THEN
    RETURN ROW(d.instance, _database_oid(), $1, (SELECT generation FROM runtime r WHERE r.target=$1), 'pool')::redis_async.control_token;
  END IF;
  UPDATE redis_async.target a SET max_inflight_batches=least(max_inflight_batches,$3), min_pool_size=$2, max_pool_size=$3 WHERE a.name=$1;
  RETURN _control ($1, 'pool');
END
$$;

CREATE OR REPLACE FUNCTION redis_async.set_retention (applied interval, retired interval)
  RETURNS void
  LANGUAGE plpgsql
  SECURITY DEFINER
  SET search_path = pg_catalog, redis_async, pg_temp
  AS $$
#variable_conflict use_column
BEGIN
  IF $1 IS NULL OR $2 IS NULL OR NOT isfinite($1) OR NOT isfinite($2) OR $1 <= interval '0' OR $2 <= interval '0' OR extract(year FROM $1) <> 0 OR extract(month FROM $1) <> 0 OR extract(year FROM $2) <> 0 OR extract(month FROM $2) <> 0 THEN
    RAISE EXCEPTION 'retention intervals must be positive, finite and have no calendar months';
  END IF;
  PERFORM _track ('@control', 0);
  PERFORM FROM database_control FOR UPDATE;
  INSERT INTO retention_policy (singleton, applied, retired) VALUES (TRUE, make_interval(secs => extract(epoch FROM $1)::double precision), make_interval(secs => extract(epoch FROM $2)::double precision))
    ON CONFLICT (singleton) DO UPDATE SET applied=EXCLUDED.applied, retired=EXCLUDED.retired;
END
$$;

CREATE OR REPLACE FUNCTION redis_async._prefixes (p text[])
  RETURNS boolean
  LANGUAGE sql
  IMMUTABLE
  AS $$
  SELECT
    coalesce(cardinality(p) BETWEEN 1 AND 64
      AND NOT EXISTS (
        SELECT
        FROM unnest(p) k
      WHERE
        k IS NULL
        OR octet_length(k)
        NOT BETWEEN 1 AND 256
        OR starts_with ('__pg_redis_async:', k)
        OR starts_with (k, '__pg_redis_async:')), FALSE)
$$;

CREATE OR REPLACE FUNCTION redis_async.register_script (name text, version text, source text, key_prefixes text[])
  RETURNS text
  LANGUAGE plpgsql
  SECURITY DEFINER
  SET search_path = pg_catalog, redis_async, pg_temp
  AS $$
#variable_conflict use_column
DECLARE
  h text;
BEGIN
  IF $1 IS NULL OR $1 !~ '^[a-z][a-z0-9_]{0,47}$' OR $2 IS NULL OR $2 !~ '^[[:alnum:]_.-]{1,48}$' OR NOT _prefixes ($4) OR $3 IS NULL OR octet_length($3) > 16384 THEN
    RAISE EXCEPTION 'invalid script registration';
  END IF;
  PERFORM
    _track ('@control', 0);
  h := encode(sha256 (convert_to($3, 'UTF8')), 'hex');
  INSERT INTO script
    VALUES ($1, $2, _compile ($3), h, $4);
  RETURN h;
END
$$;

CREATE OR REPLACE FUNCTION redis_async.register_projector (name text, version text, function_signature regprocedure, required_capabilities text[] DEFAULT '{}', allowed_scripts text[] DEFAULT '{}')
  RETURNS void
  LANGUAGE plpgsql
  SECURITY DEFINER
  SET search_path = pg_catalog, redis_async, pg_temp
  AS $$
#variable_conflict use_column
DECLARE
  f record;
BEGIN
  PERFORM
    _track ('@control', 0);
  SELECT
    p.*,
    n.nspname
  INTO
    STRICT f
  FROM
    pg_proc p
    JOIN pg_namespace n ON n.oid = p.pronamespace
  WHERE
    p.oid = $3;
  IF $1 IS NULL OR $1 !~ '^[a-z][a-z0-9_]{0,47}$' OR $2 IS NULL OR $2 !~ '^[[:alnum:]_.-]{1,48}$' OR NOT pg_has_role(SESSION_USER, f.proowner, 'USAGE') OR f.prokind != 'f' OR f.provolatile != 's' OR f.prosecdef OR f.proretset OR f.proargtypes != '25 3802'::oidvector OR f.prorettype != 'jsonb'::regtype OR f.nspname LIKE 'pg_temp%' OR f.nspname IN ('pg_catalog', 'redis_async') OR NOT EXISTS(SELECT FROM unnest(f.proconfig) c WHERE c LIKE 'search_path=%' AND c !~ '(\$user|pg_temp)') THEN
    RAISE EXCEPTION 'expected versioned STABLE invoker (text,jsonb) -> jsonb function in a consumer schema';
  END IF;
  IF $4 IS NULL OR cardinality($4) > 32 OR EXISTS (
    SELECT
    FROM
      unnest($4) c
    WHERE
      c IS NULL OR c !~ '^[A-Za-z][A-Za-z0-9.]{0,31}$') OR $5 IS NULL OR cardinality($5) > 32 OR EXISTS (
  SELECT
  FROM
    unnest($5) i
  WHERE
    NOT EXISTS (
    SELECT
    FROM
      script s
    WHERE
      s.name || '@' || s.version = i)) THEN
    RAISE EXCEPTION 'invalid capability or script reference';
  END IF;
  INSERT INTO projector_version(name,version,signature,digest,capabilities,scripts)
    VALUES ($1, $2, format('%I.%I(text,jsonb)', f.nspname, f.proname), _projector_digest($3), $4, $5);
  INSERT INTO projector (name)
    VALUES ($1)
  ON CONFLICT
    DO NOTHING;
END
$$;

CREATE OR REPLACE FUNCTION redis_async.configure_projector_policy (name text, allowed_roles regrole[], allowed_targets text[], key_prefixes text[])
  RETURNS void
  LANGUAGE plpgsql
  SECURITY DEFINER
  SET search_path = pg_catalog, redis_async, pg_temp
  AS $$
#variable_conflict use_column
DECLARE
  pid uuid;
BEGIN
  IF NOT _prefixes ($4) OR coalesce(cardinality($2), 0)
    NOT BETWEEN 1 AND 128 OR array_position($2, NULL) IS NOT NULL OR coalesce(cardinality($3), 0)
    NOT BETWEEN 1 AND 16 OR EXISTS (
    SELECT
    FROM
      unnest($3) x
    WHERE
      NOT EXISTS (
      SELECT
      FROM
        target t
      WHERE
        t.name = x AND NOT retired)) THEN
    RAISE EXCEPTION 'invalid admission policy';
  END IF;
  PERFORM
    _track ('@control', 0);
  INSERT INTO POLICY (projector, roles, targets, prefixes)
    VALUES ($1, ARRAY(SELECT r.rolname::text FROM unnest($2) x JOIN pg_roles r ON r.oid=x::oid), $3, $4)
  RETURNING
    id
  INTO
    pid;
  UPDATE
    projector p
  SET
    policy = pid
  WHERE
    p.name = $1;
  IF NOT FOUND THEN
    RAISE EXCEPTION 'unknown projector';
  END IF;
END
$$;

CREATE OR REPLACE FUNCTION redis_async.activate_projector (name text, version text)
  RETURNS void
  LANGUAGE plpgsql
  SECURITY DEFINER
  SET search_path = pg_catalog, redis_async, pg_temp
  AS $$
#variable_conflict use_column
BEGIN
  PERFORM
    _track ('@control', 0);
  UPDATE
    projector p
  SET
    version = $2,
    revision = revision + 1
  WHERE
    p.name = $1
    AND POLICY IS NOT NULL
    AND $2 IS NOT NULL;
  IF NOT FOUND THEN
    RAISE EXCEPTION 'configure policy first';
  END IF;
END
$$;

CREATE OR REPLACE FUNCTION redis_async.configure_limits(limits jsonb,target text DEFAULT NULL) RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,redis_async,pg_temp AS $$
#variable_conflict use_column
DECLARE q quota_policy;
BEGIN
 IF $1 IS NULL OR jsonb_typeof($1)<>'object' OR $1='{}'::jsonb OR EXISTS(SELECT FROM jsonb_each($1) e WHERE key NOT IN ('active_rows','active_bytes','terminal_rows','terminal_bytes') OR value::text !~ '^[1-9][0-9]{0,14}$') THEN RAISE EXCEPTION 'unknown or invalid hard limit';END IF;
 IF $1 ? 'terminal_bytes' AND ($1->>'terminal_bytes')::bigint<256 THEN RAISE EXCEPTION 'terminal_bytes must be at least 256';END IF;
 -- Serialize before reading/merging, including a previously absent policy.
 -- An UPSERT alone can overwrite a concurrent update to another field using
 -- the stale _limits snapshot. Ordinary admission never takes this row lock.
 PERFORM FROM database_control FOR UPDATE;
 IF $2 IS NOT NULL AND NOT EXISTS(SELECT FROM redis_async.target t WHERE t.name=$2 AND NOT retired) THEN RAISE EXCEPTION 'unknown target';END IF;
 PERFORM _quota_init(coalesce($2,''));
 SELECT * INTO q FROM _limits(coalesce($2,''));
 INSERT INTO quota_policy(scope,active_rows,active_bytes,terminal_rows,terminal_bytes,overflow,minimum_retention)
 VALUES(q.scope,coalesce(($1->>'active_rows')::bigint,q.active_rows),coalesce(($1->>'active_bytes')::bigint,q.active_bytes),coalesce(($1->>'terminal_rows')::bigint,q.terminal_rows),coalesce(($1->>'terminal_bytes')::bigint,q.terminal_bytes),q.overflow,q.minimum_retention)
 ON CONFLICT(scope) DO UPDATE SET active_rows=excluded.active_rows,active_bytes=excluded.active_bytes,terminal_rows=excluded.terminal_rows,terminal_bytes=excluded.terminal_bytes RETURNING * INTO q;
 PERFORM _quota_limits(q.scope,q.active_rows,q.active_bytes,least(q.terminal_rows,q.terminal_bytes/256));
END
$$;



CREATE OR REPLACE FUNCTION redis_async.enqueue_batch(target text,projector text,logical_keys text[]) RETURNS redis_async.receipt[] LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,redis_async,pg_temp AS $$
#variable_conflict use_column
DECLARE p redis_async.projector; who oid:=_actor(); result receipt[]; r receipt; c bigint;
BEGIN
 IF coalesce(cardinality($3),0) NOT BETWEEN 1 AND 1024 OR array_ndims($3)<>1 OR EXISTS(SELECT FROM unnest($3) k WHERE k IS NULL OR octet_length(k) NOT BETWEEN 1 AND 1024) THEN RAISE EXCEPTION 'expected 1..1024 valid keys';END IF;
 SELECT * INTO p FROM _admission($1,$2,who);
 PERFORM _quota_init($1);
 LOCK TABLE outbox_active,dirty_set IN ROW EXCLUSIVE MODE;SELECT sum(512+octet_length(k)) INTO c FROM unnest($3) k;
 IF NOT _admit($1,cardinality($3),c,cardinality($3)) THEN RETURN '{}'::receipt[];END IF;
 WITH added AS(INSERT INTO outbox_active(target,projector,version,revision,policy,logical_key,owner_role,cost)
 SELECT $1,$2,p.version,p.revision,p.policy,k,who,512+octet_length(k) FROM unnest($3) WITH ORDINALITY x(k,n) ORDER BY n RETURNING target,seq)
 SELECT array_agg(ROW(target,seq)::receipt ORDER BY seq) INTO result FROM added;
 FOREACH r IN ARRAY result LOOP PERFORM _track(r.target,r.seq);END LOOP;RETURN result;
END
$$;

CREATE OR REPLACE FUNCTION redis_async.enqueue (target text, projector text, logical_key text)
  RETURNS redis_async.receipt
  LANGUAGE sql
  SECURITY DEFINER
  SET search_path = pg_catalog, redis_async, pg_temp
  AS $$
  SELECT
    (enqueue_batch ($1, $2, ARRAY[$3]))[1]
$$;

CREATE OR REPLACE FUNCTION redis_async.transaction_receipts (targets text[])
  RETURNS redis_async.receipt[]
  LANGUAGE plpgsql
  SECURITY DEFINER
  SET search_path = pg_catalog, redis_async, pg_temp
  AS $$
#variable_conflict use_column
BEGIN
  IF coalesce(cardinality($1), 0)
    NOT BETWEEN 1 AND 1024 OR EXISTS (
    SELECT
    FROM
      unnest($1) x
    WHERE
      NOT EXISTS (
      SELECT
      FROM
        target t
      WHERE
        t.name = x)) THEN
    RAISE EXCEPTION 'explicit known targets required';
  END IF;
  RETURN ARRAY (
    SELECT
      ROW (x.target,
        x.seq)::receipt
    FROM
      jsonb_to_recordset(_local ()) x (target text,
        seq bigint)
    WHERE
      x.target = ANY ($1)
      AND x.seq > 0
    ORDER BY
      x.target,
      x.seq);
END
$$;

CREATE OR REPLACE FUNCTION redis_async._check_receipts (r redis_async.receipt[])
  RETURNS void
  LANGUAGE plpgsql
  SET search_path = pg_catalog, redis_async, pg_temp
  AS $$
#variable_conflict use_column
BEGIN
  IF coalesce(cardinality(r), 0)
    NOT BETWEEN 1 AND 1024 OR array_ndims(r) != 1 OR EXISTS (
    SELECT
    FROM
      unnest(r) x
    WHERE
      x.seq IS NULL OR x.seq < 1 OR NOT EXISTS (
      SELECT
      FROM
        target t
      WHERE
        t.name = x.target)) THEN
    RAISE EXCEPTION 'expected 1..1024 explicit valid tickets for known targets'
      USING ERRCODE = '22023';
  END IF;
END
$$;

CREATE OR REPLACE FUNCTION redis_async.receipt_status (receipts redis_async.receipt[])
  RETURNS SETOF redis_async.receipt_state
  LANGUAGE plpgsql
  SECURITY DEFINER
  SET search_path = pg_catalog, redis_async, pg_temp
  AS $$
#variable_conflict use_column
DECLARE
  item record;
  who oid := _actor();
  can_read boolean := EXISTS(SELECT FROM access_policy p JOIN pg_roles r ON r.rolname=p.role_name WHERE p.read_all AND pg_has_role(who,r.oid,'USAGE'))
  OR (
    SELECT
      rolsuper
    FROM
      pg_roles
    WHERE
      oid = who);
BEGIN
  PERFORM
    _check_receipts ($1);
  FOR item IN
  SELECT
    x.target,
    x.seq,
    coalesce(a.owner_role, t.owner_role) AS owner_role,
    CASE WHEN a.state = 'dead' THEN
      'dead'
    WHEN a.seq IS NOT NULL THEN
      'pending'
    ELSE
      coalesce(t.state, 'unknown')
    END AS status,
    CASE WHEN a.state = 'dead' THEN
      a.reason
    WHEN a.seq IS NOT NULL THEN
      coalesce(a.reason, CASE WHEN NOT r.enabled
          OR d.desired != 'active' THEN
          'paused'
        END, r.error_code, 'queued')
    ELSE
      coalesce(t.reason, CASE WHEN t.seq IS NULL THEN
          'not_found'
        END)
    END AS reason,
    CASE WHEN a.state IN ('pending', 'retry') THEN
      nullif (greatest (a.next_attempt_at, r.retry_at), '-infinity')
    END AS next_attempt_at
  FROM ( SELECT DISTINCT
      z.target,
      z.seq
    FROM
      unnest($1) z) x
  CROSS JOIN database_control d
  JOIN runtime r ON r.target = x.target
  LEFT JOIN outbox_active a ON (a.target,
    a.seq) = (x.target,
    x.seq)
  LEFT JOIN receipt_terminal t ON (t.target,
    t.seq) = (x.target,
    x.seq)
ORDER BY
  x.target,
  x.seq LOOP
    IF item.owner_role IS NOT NULL AND item.owner_role <> who AND NOT can_read THEN
      IF coalesce((SELECT receipt_privacy FROM security_policy),'unknown')='error' THEN RAISE EXCEPTION 'receipt unavailable' USING ERRCODE='42501'; END IF;
      item.status:='unknown';item.reason:='not_found';item.next_attempt_at:=NULL;
END IF;
  RETURN NEXT ROW (item.target,
    item.seq,
    item.status,
    item.reason,
    item.next_attempt_at)::receipt_state;
END LOOP;
END
$$;

CREATE OR REPLACE FUNCTION redis_async._wait_begin(ms integer) RETURNS bigint LANGUAGE plpgsql SET search_path=pg_catalog,redis_async,pg_temp AS $$
#variable_conflict use_column
DECLARE b int;
BEGIN
 IF ms IS NULL OR ms NOT BETWEEN 0 AND 30000 OR current_setting('transaction_isolation') NOT IN ('read committed','read uncommitted') THEN RAISE EXCEPTION 'wait requires READ COMMITTED and timeout 0..30000 ms';END IF;
 FOR b IN 0..63 LOOP IF pg_try_advisory_xact_lock(1970651251,b) THEN RETURN _monotonic_ms();END IF;END LOOP;
 RAISE EXCEPTION 'wait slots exhausted';
END
$$;

CREATE OR REPLACE FUNCTION redis_async.wait_synced (receipts redis_async.receipt[], timeout_ms int DEFAULT 200)
  RETURNS redis_async.wait_result
  LANGUAGE plpgsql
  SECURITY DEFINER
  SET search_path = pg_catalog, redis_async, pg_temp
  AS $$
#variable_conflict use_column
DECLARE
  started bigint := _wait_begin ($2);
  observed bigint;
  elapsed int;
  items receipt_state[];
  bad boolean;
  ok boolean;
BEGIN
  IF EXISTS (
    SELECT
    FROM
      jsonb_to_recordset(_local ()) l (target text,
        seq bigint)
      JOIN unnest($1) x USING (target, seq)) THEN
  RAISE EXCEPTION 'commit the enqueue transaction before waiting';
END IF;
  LOOP
    observed:=_wait_generation();
    SELECT
      array_agg(s ORDER BY s.target, s.seq),
      bool_or(s.status IN ('dead', 'unknown', 'retired')),
      bool_and(s.status = 'applied')
    INTO
      items,
      bad,
      ok
    FROM
      receipt_status ($1) s;
    elapsed := (_monotonic_ms() - started)::integer;
    IF bad OR ok OR elapsed >= $2 THEN
      RETURN (
        CASE WHEN bad THEN
          'terminal'
        WHEN ok THEN
          'applied'
        ELSE
          'timeout'
        END,
        items,
        elapsed);
    END IF;
    PERFORM
      _wait_change(observed,least(1000,$2-elapsed));
  END LOOP;
END
$$;

SET LOCAL search_path=pg_catalog,redis_async,pg_temp;
CREATE OR REPLACE FUNCTION redis_async._settings() RETURNS jsonb LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog,redis_async,pg_temp AS $$
 SELECT jsonb_build_object('desired',d.desired,'generation',d.generation,'sealed',d.sealed,'reload',d.reload_generation,'targets',coalesce((SELECT jsonb_agg(
 (to_jsonb(t)-'retired'-'retirement_reason'-'name'-'server_name')||jsonb_build_object('name',t.name,'server',t.server_name,'slot',r.slot,'gen',r.generation,'epoch',r.epoch,'may_write',r.writer_epoch>r.sealed_epoch,'sealed',r.sealed,'active',r.enabled AND d.desired='active','ready',r.retry_at IS NULL OR r.retry_at<=statement_timestamp(),'fence','__pg_redis_async:'||d.instance||':'||_database_oid()||':'||t.name,'token_prefix',d.fence_started) ORDER BY r.slot)
 FROM target t JOIN runtime r ON r.target=t.name WHERE NOT t.retired),'[]')) FROM database_control d
$$;
CREATE OR REPLACE FUNCTION redis_async._epoch(j jsonb) RETURNS bigint LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog,redis_async,pg_temp SET synchronous_commit=on AS $$
 UPDATE runtime SET epoch=epoch+1,last_dispatch=clock_timestamp(),total_reconnects=total_reconnects+1 WHERE target=j->>'t' AND generation=(j->>'g')::bigint AND slot IS NOT NULL RETURNING epoch
$$;
CREATE OR REPLACE FUNCTION redis_async._secret_update(j jsonb) RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,redis_async,pg_temp AS $$
#variable_conflict use_column
BEGIN
 UPDATE runtime SET secret_digest=j->>'digest',sealed=CASE WHEN NOT enabled AND sealed=generation AND writer_epoch=sealed_epoch THEN generation+1 ELSE sealed END,generation=generation+1,retry_at=NULL WHERE target=j->>'t' AND generation=(j->>'g')::bigint AND secret_digest IS DISTINCT FROM j->>'digest';
 IF FOUND THEN PERFORM _track('@control',0);RETURN true;END IF;
 RETURN EXISTS(SELECT FROM runtime WHERE target=j->>'t' AND generation=(j->>'g')::bigint AND secret_digest=j->>'digest');
END
$$;
CREATE OR REPLACE FUNCTION redis_async._secret(j jsonb) RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,redis_async,pg_temp AS $$
BEGIN
 PERFORM _secret_update(j);
END
$$;
CREATE OR REPLACE FUNCTION redis_async._grant_session(j jsonb) RETURNS boolean LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog,redis_async,pg_temp AS $$
 UPDATE runtime SET writer_epoch=epoch WHERE target=j->>'t' AND generation=(j->>'g')::bigint AND epoch=(j->>'epoch')::bigint AND enabled AND EXISTS(SELECT FROM database_control WHERE desired='active') RETURNING true
$$;
CREATE OR REPLACE FUNCTION redis_async._seal(j jsonb) RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,redis_async,pg_temp AS $$
BEGIN
 UPDATE runtime SET sealed=generation,sealed_epoch=epoch,retry_at=NULL,error_code=NULL WHERE target=j->>'t' AND generation=(j->>'g')::bigint AND epoch=(j->>'epoch')::bigint AND (NOT enabled OR EXISTS(SELECT FROM database_control WHERE desired<>'active'));
 IF NOT FOUND THEN RETURN false;END IF;PERFORM _track('@control',0);RETURN true;
END
$$;
CREATE OR REPLACE FUNCTION redis_async._db_seal(g bigint) RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,redis_async,pg_temp AS $$
BEGIN
 UPDATE database_control SET sealed=g WHERE generation=g AND desired<>'active' AND NOT EXISTS(SELECT FROM runtime WHERE slot IS NOT NULL AND sealed<>generation);
 IF NOT FOUND THEN RETURN false;END IF;PERFORM _track('@control',0);RETURN true;
END
$$;
CREATE OR REPLACE FUNCTION redis_async._connected(j jsonb) RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,redis_async,pg_temp AS $$
BEGIN
 -- A cold witness is persisted in Redis alongside bootstrap, so losing its
 -- reply cannot hide cache loss on the next connection. Reconnect and resync
 -- acknowledgement retain cache_bootstrap and never create a new alert alone.
 UPDATE runtime SET resync_required=resync_required OR writer_epoch>0 OR total_applied>0,cache_bootstrap=j->>'bootstrap_witness',metrics=jsonb_set(metrics,'{cache_cold_events_total}',to_jsonb(coalesce((metrics->>'cache_cold_events_total')::bigint,0)+1))
 WHERE target=j->>'t' AND generation=(j->>'g')::bigint AND epoch=(j->>'epoch')::bigint AND j->>'bootstrap_witness' IS NOT NULL AND cache_bootstrap IS DISTINCT FROM j->>'bootstrap_witness';
 PERFORM _net(j);
END
$$;
CREATE OR REPLACE FUNCTION redis_async._net(j jsonb) RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,redis_async,pg_temp AS $$
#variable_conflict use_column
DECLARE due timestamptz;
BEGIN
 UPDATE runtime SET net_failures=CASE WHEN j->>'err' IS NULL THEN 0 ELSE least(net_failures+1,30) END,total_failures=total_failures+(j->>'err' IS NOT NULL)::int,error_code=j->>'err',retry_at=CASE WHEN j->>'err' IS NOT NULL THEN clock_timestamp()+make_interval(secs=>least(30,0.1*power(2,least(net_failures,9)))*(0.8+0.4*random())) END,last_dispatch=clock_timestamp() WHERE target=j->>'t' AND generation=(j->>'g')::bigint RETURNING retry_at INTO due;
 IF NOT FOUND THEN RETURN;END IF;
 UPDATE outbox_active SET state='retry',total_attempts=total_attempts+1,reason=j->>'err',next_attempt_at=due WHERE target=j->>'t' AND seq IN(SELECT jsonb_array_elements_text(coalesce(j->'ids','[]'))::bigint) AND state IN ('pending','retry') AND due IS NOT NULL;
 PERFORM _track('@ack',0);
END
$$;
CREATE OR REPLACE FUNCTION redis_async._take_batch(j jsonb,max_rows integer DEFAULT 128,max_keys integer DEFAULT 32) RETURNS jsonb LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog,redis_async,pg_temp AS $$
 WITH receipt_head AS MATERIALIZED(
 SELECT a.target,a.seq,a.projector,a.version,a.revision,a.policy,a.logical_key,0::bigint dirty_gen,a.next_attempt_at,a.created_at FROM outbox_active a WHERE a.target=j->>'t' AND state IN('pending','retry') AND next_attempt_at<=statement_timestamp()
 AND NOT (jsonb_build_array(a.projector,a.logical_key)::text=ANY(ARRAY(SELECT jsonb_array_elements_text(coalesce(j->'exclude','[]')))))
 AND NOT EXISTS(SELECT FROM outbox_active b WHERE (b.target,b.projector,b.logical_key)=(a.target,a.projector,a.logical_key) AND b.revision<a.revision AND b.state IN('pending','retry'))
 AND NOT EXISTS(SELECT FROM dirty_set b WHERE (b.target,b.projector,b.logical_key)=(a.target,a.projector,a.logical_key) AND b.revision<a.revision AND b.state IN('pending','retry')) ORDER BY next_attempt_at,seq LIMIT 256),
 dirty_head AS MATERIALIZED(
 SELECT a.target,NULL::bigint seq,a.projector,a.version,a.revision,a.policy,a.logical_key,a.dirty_gen,a.next_attempt_at,a.created_at FROM dirty_set a WHERE a.target=j->>'t' AND state IN('pending','retry') AND next_attempt_at<=statement_timestamp()
 AND NOT (jsonb_build_array(a.projector,a.logical_key)::text=ANY(ARRAY(SELECT jsonb_array_elements_text(coalesce(j->'exclude','[]')))))
 AND NOT EXISTS(SELECT FROM outbox_active b WHERE (b.target,b.projector,b.logical_key)=(a.target,a.projector,a.logical_key) AND b.revision<a.revision AND b.state IN('pending','retry'))
 AND NOT EXISTS(SELECT FROM dirty_set b WHERE (b.target,b.projector,b.logical_key)=(a.target,a.projector,a.logical_key) AND b.revision<a.revision AND b.state IN('pending','retry')) ORDER BY next_attempt_at LIMIT 256),
 candidates AS(SELECT * FROM receipt_head UNION ALL SELECT * FROM dirty_head),
 head AS MATERIALIZED(SELECT a.* FROM candidates a JOIN runtime r ON r.target=a.target CROSS JOIN database_control d WHERE r.enabled AND r.generation=(j->>'g')::bigint AND d.desired='active' ORDER BY next_attempt_at,created_at,seq NULLS LAST LIMIT 512),
 identities AS(SELECT projector,logical_key,min(next_attempt_at) due,min(created_at) age FROM head GROUP BY projector,logical_key ORDER BY due,age LIMIT least(greatest(max_keys,1),128)),
 selected AS(SELECT h.* FROM head h JOIN identities i USING(projector,logical_key) WHERE (h.revision,h.policy)=(SELECT z.revision,z.policy FROM head z WHERE (z.projector,z.logical_key)=(h.projector,h.logical_key) ORDER BY z.revision,z.created_at,z.seq NULLS LAST LIMIT 1) ORDER BY h.next_attempt_at,h.created_at,h.seq NULLS LAST LIMIT least(greatest(max_rows,1),1024)),
 grouped AS(SELECT target,projector,version,revision,policy,logical_key,coalesce(jsonb_agg(seq ORDER BY seq) FILTER(WHERE seq IS NOT NULL),'[]') ids,max(dirty_gen) dirty_gen,min(created_at) created_at FROM selected GROUP BY target,projector,version,revision,policy,logical_key)
 SELECT coalesce(jsonb_agg(jsonb_build_object('ids',a.ids,'identity',jsonb_build_array(a.projector,a.logical_key)::text,'projector',a.projector,'key',a.logical_key,'dirty_gen',a.dirty_gen,'revision',a.revision,'created_at',a.created_at,'sig',v.signature,'digest',v.digest,'digest_mode',v.digest_mode,'ctx',jsonb_build_object('target',a.target,'version',a.version),'prefixes',p.prefixes,'caps',v.capabilities,'scripts',coalesce((SELECT jsonb_object_agg(s.name||'@'||s.version,jsonb_build_object('compiled',s.compiled,'prefixes',s.prefixes)) FROM script s WHERE s.name||'@'||s.version=ANY(v.scripts)),'{}')) ORDER BY a.created_at),'[]') FROM grouped a JOIN projector_version v ON (v.name,v.version)=(a.projector,a.version) JOIN policy p ON p.id=a.policy
$$;
CREATE OR REPLACE FUNCTION redis_async._take(j jsonb) RETURNS jsonb LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog,redis_async,pg_temp AS $$ SELECT _take_batch($1,128,1)->0 $$;
-- INVOKER, READ ONLY transaction is established by the native sender. Each call
-- has its own PL/pgSQL exception subtransaction and structured diagnostics.
CREATE OR REPLACE FUNCTION redis_async._evaluate(j jsonb) RETURNS jsonb LANGUAGE plpgsql SET search_path=pg_catalog AS $$
#variable_conflict use_column
DECLARE f record; v jsonb; sig regprocedure;
BEGIN
 sig:=to_regprocedure(j->>'sig');IF sig IS NULL THEN RETURN jsonb_build_object('error','projector_missing');END IF;
 SELECT p.*,n.nspname INTO f FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace WHERE p.oid=sig;
 IF NOT has_schema_privilege(current_user,f.nspname,'USAGE') OR NOT has_function_privilege(current_user,sig,'EXECUTE') THEN RETURN jsonb_build_object('error','projector_permission_denied');END IF;
 IF f.provolatile<>'s' OR f.prosecdef OR f.proargtypes<>'25 3802'::oidvector OR f.prorettype<>'jsonb'::regtype OR NOT EXISTS(SELECT FROM unnest(f.proconfig) c WHERE c LIKE 'search_path=%' AND c !~ '(\$user|pg_temp)') THEN RETURN jsonb_build_object('error','projector_sql_error');END IF;
 IF j->>'digest_mode'='canonical' AND redis_async._projector_digest(sig) IS DISTINCT FROM j->>'digest' THEN RETURN jsonb_build_object('error','projector_digest_mismatch');END IF;
 EXECUTE format('SELECT %I.%I($1,$2)',f.nspname,f.proname) INTO v USING j->>'key',coalesce(j->'ctx','{}')||jsonb_build_object('projection_time',statement_timestamp());
 IF v IS NULL THEN RETURN jsonb_build_object('error','projector_null_output');END IF;
 IF octet_length(v::text)>262144 THEN RETURN jsonb_build_object('error','projector_output_too_large');END IF;
 RETURN jsonb_build_object('plan',v);
EXCEPTION WHEN query_canceled THEN RETURN jsonb_build_object('error','projector_timeout');WHEN insufficient_privilege THEN RETURN jsonb_build_object('error','projector_permission_denied');WHEN OTHERS THEN RETURN jsonb_build_object('error','projector_sql_error');
END
$$;
CREATE OR REPLACE FUNCTION redis_async._ensure_terminal_partition(at timestamptz DEFAULT clock_timestamp()) RETURNS void LANGUAGE plpgsql SET search_path=pg_catalog,redis_async,pg_temp AS $$
#variable_conflict use_column
DECLARE d date:=(at AT TIME ZONE 'UTC')::date;n text:='receipt_'||to_char(d,'YYYYMMDD');
BEGIN
 IF to_regclass('redis_async.'||n) IS NOT NULL THEN RETURN;END IF;
 PERFORM pg_advisory_xact_lock(1970651254,0);
 IF to_regclass('redis_async.'||n) IS NULL THEN
  -- ATTACH takes SHARE UPDATE EXCLUSIVE on the parent, compatible with receipt
  -- readers and normal ACK writes. The validated bound avoids a heap scan.
  EXECUTE format('CREATE TABLE redis_async.%I (LIKE redis_async.receipt_terminal INCLUDING ALL, CHECK (terminal_at >= %L::timestamptz AND terminal_at < %L::timestamptz))',n,d::text||' 00:00:00+00',(d+1)::text||' 00:00:00+00');
  EXECUTE format('REVOKE ALL ON redis_async.%I FROM PUBLIC',n);
  EXECUTE format('ALTER TABLE redis_async.receipt_terminal ATTACH PARTITION redis_async.%I FOR VALUES FROM (%L) TO (%L)',n,d::text||' 00:00:00+00',(d+1)::text||' 00:00:00+00');
  EXECUTE format('ALTER EXTENSION pg_redis_async ADD TABLE redis_async.%I',n);
 END IF;
END
$$;
CREATE OR REPLACE FUNCTION redis_async._finish_at(t text,ids bigint[],s text,why text,at timestamptz) RETURNS integer LANGUAGE plpgsql SET search_path=pg_catalog,redis_async,pg_temp AS $$
#variable_conflict use_column
DECLARE n bigint;b bigint;
BEGIN
 IF coalesce(cardinality(ids),0)=0 THEN RETURN 0;END IF;
 PERFORM _quota_init(t);PERFORM _ensure_terminal_partition(at);
 WITH locked AS MATERIALIZED(SELECT target,seq FROM outbox_active WHERE target=t AND seq=ANY(ids) ORDER BY seq FOR UPDATE), removed AS(DELETE FROM outbox_active a USING locked l WHERE (a.target,a.seq)=(l.target,l.seq) RETURNING a.*), inserted AS(INSERT INTO receipt_terminal(target,seq,owner_role,state,reason,terminal_at) SELECT target,seq,owner_role,s,why,at FROM removed RETURNING seq)
 SELECT count(*),coalesce(sum(cost),0) INTO n,b FROM removed;
 IF n>0 THEN PERFORM _quota_release('',n,b,0);PERFORM _quota_release(t,n,b,0);END IF;
 PERFORM _track('@ack',0);RETURN n::integer;
END
$$;
CREATE OR REPLACE FUNCTION redis_async._finish(t text,ids bigint[],s text,why text) RETURNS integer LANGUAGE sql SET search_path=pg_catalog,redis_async,pg_temp AS $$ SELECT _finish_at(t,ids,s,why,clock_timestamp()) $$;
CREATE OR REPLACE FUNCTION redis_async._result_batch(j jsonb) RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,redis_async,pg_temp AS $$
#variable_conflict use_column
DECLARE u jsonb;w jsonb;e text;max_attempts int;n int;dt record;lat double precision;bucket text;done bigint:=0;coalesced bigint:=0;events bigint:=0;configs bigint:=0;last_error text;hist jsonb:='{}';
BEGIN
 PERFORM _quota_init(j->>'t');
 PERFORM FROM runtime WHERE target=j->>'t' AND generation=(j->>'g')::bigint AND epoch=(j->>'epoch')::bigint FOR UPDATE;
 IF NOT FOUND THEN RETURN;END IF;
 SELECT t.max_event_attempts INTO max_attempts FROM target t WHERE name=j->>'t';
 IF j->>'target_error' IS NOT NULL THEN PERFORM _net(j||jsonb_build_object('err',j->>'target_error','ids','[]'::jsonb));END IF;
 FOR u IN SELECT value FROM jsonb_array_elements(coalesce(j->'units','[]')) LOOP
  w:=u->'work';e:=u->>'error';
  IF e IS NULL THEN
   n:=_finish(j->>'t',ARRAY(SELECT jsonb_array_elements_text(w->'ids')::bigint),'applied',CASE WHEN (u->>'noop')::boolean THEN 'noop' END);
   WITH removed AS(DELETE FROM dirty_set WHERE target=j->>'t' AND projector=w->>'projector' AND logical_key=w->>'key' AND dirty_gen=(w->>'dirty_gen')::bigint RETURNING cost,dirty_gen) SELECT count(*) n,coalesce(sum(cost),0)::bigint bytes,coalesce(sum(greatest(dirty_gen-1,0)),0)::bigint coalesced INTO dt FROM removed;
   IF dt.n>0 THEN PERFORM _quota_release('',dt.n,dt.bytes,0);PERFORM _quota_release(j->>'t',dt.n,dt.bytes,0);END IF;
   done:=done+n+dt.n;coalesced:=coalesced+greatest(n-1,0)+dt.coalesced;
   IF w->>'created_at' IS NOT NULL THEN
    lat:=greatest(0,extract(epoch FROM (clock_timestamp()-(w->>'created_at')::timestamptz))*1000);
    bucket:=CASE WHEN lat<=1 THEN 'le_1ms' WHEN lat<=5 THEN 'le_5ms' WHEN lat<=20 THEN 'le_20ms' WHEN lat<=100 THEN 'le_100ms' WHEN lat<=1000 THEN 'le_1s' ELSE 'gt_1s' END;
    hist:=jsonb_set(hist,ARRAY['ack_'||bucket],to_jsonb(coalesce((hist->>('ack_'||bucket))::bigint,0)+1));
   END IF;
  ELSE
   UPDATE outbox_active SET total_attempts=total_attempts+1,event_attempts=event_attempts+(NOT coalesce((u->>'target_failure')::boolean,false))::int,state=CASE WHEN NOT coalesce((u->>'target_failure')::boolean,false) AND event_attempts+1>=max_attempts THEN 'dead' ELSE 'retry' END,reason=e,next_attempt_at=clock_timestamp()+make_interval(secs=>least(30,0.1*power(2,least(event_attempts,9)))) WHERE target=j->>'t' AND seq IN(SELECT jsonb_array_elements_text(w->'ids')::bigint) AND state IN('pending','retry');
   UPDATE dirty_set SET event_attempts=event_attempts+(NOT coalesce((u->>'target_failure')::boolean,false))::int,state=CASE WHEN NOT coalesce((u->>'target_failure')::boolean,false) AND event_attempts+1>=max_attempts THEN 'dead' ELSE 'retry' END,reason=e,next_attempt_at=clock_timestamp()+make_interval(secs=>least(30,0.1*power(2,least(event_attempts,9)))) WHERE target=j->>'t' AND projector=w->>'projector' AND logical_key=w->>'key' AND dirty_gen=(w->>'dirty_gen')::bigint;
   events:=events+(NOT coalesce((u->>'target_failure')::boolean,false))::int;
   configs:=configs+(e IN('projector_missing','projector_digest_mismatch','projector_permission_denied','script_not_allowed','missing_capability'))::int;last_error:=e;
  END IF;
 END LOOP;
 UPDATE runtime r SET total_applied=total_applied+done,total_coalesced=total_coalesced+coalesced,event_errors=event_errors+events,config_errors=config_errors+configs,error_code=coalesce(last_error,error_code),last_ack=CASE WHEN done>0 THEN clock_timestamp() ELSE last_ack END,total_batches=total_batches+1,
 metrics=metrics||coalesce((SELECT jsonb_object_agg(key,to_jsonb(coalesce((r.metrics->>key)::bigint,0)+value::bigint)) FROM jsonb_each_text(hist)),'{}')||coalesce(j->'metrics','{}') WHERE target=j->>'t';PERFORM _track('@ack',0);
END
$$;
CREATE OR REPLACE FUNCTION redis_async._result(j jsonb) RETURNS void LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog,redis_async,pg_temp AS $$ SELECT _result_batch(j||jsonb_build_object('units',jsonb_build_array(jsonb_build_object('work',jsonb_build_object('ids',coalesce(j->'ids','[]'),'dirty_gen',0,'created_at',(SELECT min(created_at) FROM outbox_active WHERE target=j->>'t' AND seq IN(SELECT jsonb_array_elements_text(coalesce(j->'ids','[]'))::bigint))),'error',j->>'err','noop',false)))) $$;
CREATE OR REPLACE FUNCTION redis_async._trim_applied(t text,n integer) RETURNS integer LANGUAGE plpgsql SET search_path=pg_catalog,redis_async,pg_temp AS $$
#variable_conflict use_column
DECLARE a record;total int:=0;
BEGIN
 FOR a IN WITH due AS(SELECT target,seq,terminal_at FROM receipt_terminal WHERE state='applied' AND terminal_at<statement_timestamp()-greatest((SELECT minimum_retention FROM _limits('')),coalesce((SELECT minimum_retention FROM quota_policy WHERE scope=receipt_terminal.target),interval '1 minute')) AND (t IS NULL OR target=t) ORDER BY terminal_at,target,seq LIMIT least(greatest(n,1),1000) FOR UPDATE SKIP LOCKED), removed AS(DELETE FROM receipt_terminal r USING due WHERE (r.target,r.seq,r.terminal_at)=(due.target,due.seq,due.terminal_at) RETURNING r.target,r.state) SELECT target,count(*) n,count(*) FILTER(WHERE state='applied')::bigint applied,count(*) FILTER(WHERE state='retired')::bigint retired FROM removed GROUP BY target ORDER BY target LOOP
  PERFORM _quota_release(a.target,0,0,a.n);PERFORM _quota_release('',0,0,a.n);PERFORM _quota_clean(a.target,a.n);PERFORM _quota_clean('',a.n);total:=total+a.n;
 END LOOP;RETURN total;
END
$$;
CREATE OR REPLACE FUNCTION redis_async._clean() RETURNS integer LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,redis_async,pg_temp AS $$
#variable_conflict use_column
DECLARE a record;n int:=0;k int;batch int:=coalesce(nullif(current_setting('pg_redis_async.clean_batch_size',true),'')::int,1000);budget interval:=make_interval(secs=>coalesce(nullif(current_setting('pg_redis_async.clean_budget_ms',true),'')::int,50)/1000.0);started timestamptz:=clock_timestamp();aw interval:=coalesce((SELECT applied FROM retention_policy),interval '24 hours');rw interval:=coalesce((SELECT retired FROM retention_policy),interval '168 hours');
BEGIN
 PERFORM _quota_init();
 -- Near-capacity trimming happens proactively as well as on bounded admission.
 FOR a IN SELECT name FROM target WHERE NOT retired AND ((SELECT overflow FROM _limits(name))='evict_oldest_applied' OR (SELECT overflow FROM _limits(''))='evict_oldest_applied') ORDER BY name LOOP
  IF (_quota_usage(a.name)->>'reserved_terminal_rows')::bigint*10 >= (SELECT least(terminal_rows,terminal_bytes/256) FROM _limits(a.name))*9 OR (_quota_usage('')->>'reserved_terminal_rows')::bigint*10 >= (SELECT least(terminal_rows,terminal_bytes/256) FROM _limits(''))*9 THEN n:=n+_trim_applied(a.name,1000);END IF;
  IF clock_timestamp()-started>budget THEN RETURN n;END IF;
 END LOOP;
 LOOP
  k:=0;
  FOR a IN WITH due AS(SELECT target,seq,terminal_at FROM receipt_terminal WHERE (state='applied' AND terminal_at<=statement_timestamp()-aw) OR (state='retired' AND terminal_at<=statement_timestamp()-rw) ORDER BY terminal_at,target,seq LIMIT batch FOR UPDATE SKIP LOCKED),removed AS(DELETE FROM receipt_terminal r USING due WHERE (r.target,r.seq,r.terminal_at)=(due.target,due.seq,due.terminal_at) RETURNING r.target,r.state) SELECT target,count(*) n,count(*) FILTER(WHERE state='applied')::bigint applied,count(*) FILTER(WHERE state='retired')::bigint retired FROM removed GROUP BY target ORDER BY target LOOP
   PERFORM _quota_release(a.target,0,0,a.n);PERFORM _quota_release('',0,0,a.n);n:=n+a.n;k:=k+a.n;PERFORM _quota_clean(a.target,a.n);PERFORM _quota_clean('',a.n);
  END LOOP;
  EXIT WHEN k<batch OR clock_timestamp()-started>budget;batch:=least(10000,batch*2);
 END LOOP;PERFORM _track('@ack',0);RETURN n;
END
$$;

-- Invoked by the native sender in a separate transaction. All queue APIs are
-- independent of this DDL lock; busy parents are skipped, not waited on. This
-- keeps maintenance callable through SPI on PG15-19 without transaction control.
CREATE OR REPLACE FUNCTION redis_async._maintain_partitions() RETURNS bigint LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,redis_async,pg_temp AS $$
#variable_conflict use_column
DECLARE p record;a record;d date;n bigint:=0;started timestamptz:=clock_timestamp();aw interval:=coalesce((SELECT applied FROM retention_policy),interval '24 hours');rw interval:=coalesce((SELECT retired FROM retention_policy),interval '168 hours');
BEGIN
 PERFORM _quota_init();
 IF NOT pg_try_advisory_xact_lock(1970651254,0) THEN RETURN 0;END IF;
 BEGIN
  PERFORM _ensure_terminal_partition(started);
  PERFORM _ensure_terminal_partition(started+interval '24 hours');
 EXCEPTION WHEN lock_not_available THEN RETURN 0;
 END;
 FOR p IN SELECT c.relname FROM pg_inherits i JOIN pg_class c ON c.oid=i.inhrelid WHERE i.inhparent='receipt_terminal'::regclass AND c.relname ~ '^receipt_[0-9]{8}$' ORDER BY c.relname LOOP
  d:=to_date(substring(p.relname FROM 9),'YYYYMMDD');
  IF ((d+1)::timestamp AT TIME ZONE 'UTC')>started-greatest(aw,rw) THEN CONTINUE;END IF;
  BEGIN
   LOCK TABLE ONLY receipt_terminal IN ACCESS EXCLUSIVE MODE NOWAIT;
   EXECUTE format('LOCK TABLE redis_async.%I IN ACCESS EXCLUSIVE MODE NOWAIT',p.relname);
  EXCEPTION WHEN lock_not_available THEN RETURN n;
  END;
  FOR a IN SELECT target,applied+retired n,applied,retired FROM terminal_partition_counts WHERE day=d ORDER BY target LOOP
   PERFORM _quota_state(a.target,0,0,-a.applied,-a.retired,0);PERFORM _quota_state('',0,0,-a.applied,-a.retired,0);
   PERFORM _quota_release(a.target,0,0,a.n);PERFORM _quota_release('',0,0,a.n);PERFORM _quota_clean(a.target,a.n);PERFORM _quota_clean('',a.n);n:=n+a.n;
  END LOOP;
  EXECUTE format('ALTER EXTENSION pg_redis_async DROP TABLE redis_async.%I',p.relname);
  EXECUTE format('DROP TABLE redis_async.%I',p.relname);
  DELETE FROM terminal_partition_inserts WHERE day=d;
  DELETE FROM terminal_partition_deletes WHERE day=d;
  EXIT WHEN clock_timestamp()-started>interval '50 milliseconds';
 END LOOP;
 IF n>0 THEN PERFORM _track('@ack',0);END IF;RETURN n;
END
$$;
CREATE OR REPLACE FUNCTION redis_async._has_work() RETURNS boolean LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog,redis_async,pg_temp AS $$
 SELECT d.desired<>'stopped' AND (EXISTS(SELECT FROM runtime WHERE sealed<>generation) OR (d.desired='active' AND (EXISTS(SELECT FROM outbox_active a JOIN runtime r ON r.target=a.target WHERE r.enabled AND a.state IN('pending','retry') AND a.next_attempt_at<=statement_timestamp() AND (r.retry_at IS NULL OR r.retry_at<=statement_timestamp())) OR EXISTS(SELECT FROM dirty_set a JOIN runtime r ON r.target=a.target WHERE r.enabled AND a.state IN('pending','retry') AND a.next_attempt_at<=statement_timestamp() AND (r.retry_at IS NULL OR r.retry_at<=statement_timestamp()))))) FROM database_control d
$$;

CREATE OR REPLACE FUNCTION redis_async.replay_dead_letter (target text, max_rows int DEFAULT 100)
  RETURNS integer
  LANGUAGE plpgsql
  SECURITY DEFINER
  SET search_path = pg_catalog, redis_async, pg_temp
  AS $$
#variable_conflict use_column
DECLARE
  a outbox_active;
  n int := 0;
BEGIN
  IF $2 IS NULL OR $2 NOT BETWEEN 1 AND 1000 OR NOT EXISTS (
    SELECT
    FROM
      target t
    WHERE
      t.name = $1 AND NOT retired) THEN
    RAISE EXCEPTION 'invalid replay parameters';
  END IF;
  PERFORM _quota_init($1);
  PERFORM
    _track ('@control', 0);
  FOR a IN
  SELECT
    *
  FROM
    outbox_active q
  WHERE
    q.target = $1
    AND state = 'dead' AND revision=(SELECT revision FROM projector WHERE name=q.projector)
  ORDER BY
    seq
  LIMIT $2
  FOR UPDATE
    SKIP LOCKED LOOP
      UPDATE
        outbox_active q
      SET
        state = 'pending',
        event_attempts = 0,
        next_attempt_at = '-infinity',
        reason = 'replayed'
      WHERE
        q.target = $1
        AND seq = a.seq;
      n := n + 1;
    END LOOP;
  WITH chosen AS(SELECT projector,logical_key FROM dirty_set a WHERE a.target=$1 AND a.state='dead' AND a.revision=(SELECT revision FROM projector WHERE name=a.projector) ORDER BY projector,logical_key LIMIT greatest(0,$2-n) FOR UPDATE SKIP LOCKED), changed AS(UPDATE dirty_set a SET state='pending',event_attempts=0,next_attempt_at='-infinity',reason='replayed' FROM chosen c WHERE a.target=$1 AND (a.projector,a.logical_key)=(c.projector,c.logical_key) RETURNING 1) SELECT n+count(*)::int INTO n FROM changed;
  RETURN n;
END
$$;

CREATE OR REPLACE FUNCTION redis_async._paused (t text)
  RETURNS void
  LANGUAGE plpgsql
  SET search_path = pg_catalog, redis_async, pg_temp
  AS $$
#variable_conflict use_column
BEGIN
  PERFORM
  FROM
    runtime r
  WHERE
    r.target = t
    AND NOT enabled
    AND sealed = generation
  FOR UPDATE;
  IF NOT FOUND THEN
    RAISE EXCEPTION 'pause target and confirm fence first';
  END IF;
END
$$;

CREATE OR REPLACE FUNCTION redis_async.retire_receipts (receipts redis_async.receipt[], reason text)
  RETURNS integer
  LANGUAGE plpgsql
  SECURITY DEFINER
  SET search_path = pg_catalog, redis_async, pg_temp
  AS $$
#variable_conflict use_column
DECLARE
  a record;
  n int := 0;
BEGIN
  PERFORM FROM database_control FOR UPDATE;
  PERFORM
    _check_receipts ($1);
  IF $2 IS NULL OR $2 !~ '^[a-z][a-z0-9_]{0,63}$' THEN
    RAISE EXCEPTION 'use a short audit reason code';
  END IF;
  PERFORM _quota_init();
   PERFORM
    _track ('@control', 0);
  FOR a IN
  SELECT
    x.target,
    array_agg(x.seq) ids
  FROM
    unnest($1) x
GROUP BY
  x.target
ORDER BY
  x.target LOOP
    PERFORM
      _paused (a.target);
    n := n + _finish (a.target, a.ids, 'retired', $2);
  END LOOP;
  RETURN n;
END
$$;

CREATE OR REPLACE FUNCTION redis_async.retire_target (target text, reason text)
  RETURNS void
  LANGUAGE plpgsql
  SECURITY DEFINER
  SET search_path = pg_catalog, redis_async, pg_temp
  AS $$
#variable_conflict use_column
BEGIN
  PERFORM FROM database_control FOR UPDATE;
  IF $2 IS NULL OR $2 !~ '^[a-z][a-z0-9_]{0,63}$' THEN
    RAISE EXCEPTION 'use a short audit reason code';
  END IF;
  PERFORM
    _track ('@control', 0);
  PERFORM
  FROM
    target t
  WHERE
    t.name = $1
    AND NOT retired
  FOR UPDATE;
  IF NOT FOUND THEN
    RAISE EXCEPTION 'unknown or retired target';
  END IF;
  PERFORM
    _paused ($1);
  IF EXISTS (
    SELECT
    FROM
      outbox_active q
    WHERE
      q.target = $1) THEN
  RAISE EXCEPTION 'target has outstanding receipts';
END IF;
  IF EXISTS(SELECT FROM dirty_set WHERE dirty_set.target=$1) THEN RAISE EXCEPTION 'target has outstanding dirty keys'; END IF;
  UPDATE
    runtime r
  SET
    slot = NULL
  WHERE
    r.target = $1;
  UPDATE
    target t
  SET
    retired = TRUE,
    retirement_reason = $2
  WHERE
    t.name = $1;
END
$$;

CREATE OR REPLACE FUNCTION redis_async._waiting (control redis_async.control_token, ms int, stopping boolean)
  RETURNS redis_async.control_result
  LANGUAGE plpgsql
  SET search_path = pg_catalog, redis_async, pg_temp
  AS $$
#variable_conflict use_column
DECLARE
  started bigint := _wait_begin (ms);
  d database_control;
  g bigint;
  s bigint;
  inactive boolean;
  current_action text;
  observed control_token;
  observed_change bigint;
BEGIN
  IF control.installation IS NULL OR control.generation IS NULL OR control.action IS DISTINCT FROM (
    CASE WHEN stopping THEN
      'stop'
    ELSE
      'pause'
    END)
  OR (stopping
      AND control.target IS NOT NULL)
      OR EXISTS (
        SELECT
        FROM
          jsonb_array_elements(_local ()) e
        WHERE
          e ->> 'seq' = '0') THEN
      RAISE EXCEPTION 'commit a matching pause/stop request first';
  END IF;
  LOOP
    observed_change:=_wait_generation();
    SELECT
      *
    INTO
      d
    FROM
      database_control;
    IF d.instance != control.installation OR control.database_oid IS DISTINCT FROM _database_oid() THEN
      RAISE EXCEPTION 'wrong control token database';
    END IF;
    IF control.target IS NULL THEN
      g := d.generation;
      s := d.sealed;
      current_action := CASE d.desired
      WHEN 'stopped' THEN
        'stop'
      WHEN 'paused' THEN
        'pause'
      ELSE
        'enable'
      END;
      inactive := d.desired = CASE WHEN stopping THEN
        'stopped'
      ELSE
        'paused'
      END;
    ELSE
      SELECT
        generation,
        sealed,
        NOT enabled
      INTO
        STRICT g,
        s,
        inactive
      FROM
        runtime r
      WHERE
        r.target = control.target;
      current_action := CASE WHEN inactive THEN
        'pause'
      ELSE
        'enable'
      END;
    END IF;
    observed := (d.instance, _database_oid(),
      control.target,
      g,
      current_action);
    IF g != control.generation OR NOT inactive THEN
      RETURN ('superseded'::text,
        observed);
    END IF;
    IF g = s AND (NOT stopping OR NOT EXISTS (
      SELECT
      FROM
        pg_locks
      WHERE
        locktype = 'advisory' AND DATABASE = (
        SELECT
          oid
        FROM
          pg_database
        WHERE
          datname = current_database()) AND classid = 1970651250::oid AND objid = 0::oid AND objsubid = 2 AND granted)) THEN
      RETURN (
        CASE WHEN stopping THEN
          'stopped'
        ELSE
          'quiescent'
        END,
        control);
    END IF;
    IF _monotonic_ms() - started >= ms THEN
      RETURN ('timeout'::text,
        control);
    END IF;
    PERFORM
      _wait_change(observed_change,least(1000,greatest(0,ms-(_monotonic_ms()-started)::int)));
  END LOOP;
END
$$;

CREATE OR REPLACE FUNCTION redis_async.wait_quiescent (control redis_async.control_token, timeout_ms int DEFAULT 2000)
  RETURNS redis_async.control_result
  LANGUAGE sql
  SECURITY DEFINER
  SET search_path = pg_catalog, redis_async, pg_temp
  AS $$
  SELECT
    _waiting ($1, $2, FALSE)
$$;

CREATE OR REPLACE FUNCTION redis_async.wait_worker_stopped (control redis_async.control_token, timeout_ms int DEFAULT 2000)
  RETURNS redis_async.control_result
  LANGUAGE sql
  SECURITY DEFINER
  SET search_path = pg_catalog, redis_async, pg_temp
  AS $$
  SELECT
    _waiting ($1, $2, TRUE)
$$;
-- Compatibility monitoring shape: one aggregate row per scope, no escrow locks.
CREATE VIEW redis_async.budget AS
 SELECT s.scope,0::integer bucket,q.active_rows max_rows,q.active_bytes max_bytes,q.terminal_rows max_terminal,q.terminal_bytes max_terminal_bytes,
 (u->>'active_rows')::bigint active,(u->>'active_bytes')::bigint bytes,(u->>'reserved_terminal_rows')::bigint reserved,
 (u->>'retry')::bigint retry,(u->>'dead')::bigint dead,(u->>'applied')::bigint applied,(u->>'retired')::bigint retired
 FROM(SELECT '' scope UNION ALL SELECT name FROM redis_async.target)s CROSS JOIN LATERAL redis_async._limits(s.scope)q CROSS JOIN LATERAL(SELECT redis_async._quota_usage(s.scope)u)x;
CREATE OR REPLACE FUNCTION redis_async.stats(target text DEFAULT NULL) RETURNS TABLE(target_name text,fence_key text,pending bigint,retry bigint,dead bigint,applied bigint,retired bigint,active_bytes bigint,reserved_terminal_bytes bigint,oldest_pending timestamptz,oldest_retained_terminal_at timestamptz,last_ack timestamptz,next_retry timestamptz,failures integer,event_errors bigint,error_code text,generation bigint,sealed bigint,epoch bigint,in_flight boolean,database_state text,worker_pid integer,last_dispatch timestamptz,limits jsonb) LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog,redis_async,pg_temp AS $$
 SELECT r.target,'__pg_redis_async:'||d.instance||':'||_database_oid()||':'||r.target,b.active-b.retry-b.dead,b.retry,b.dead,b.applied,b.retired,b.bytes,b.reserved*256,
 (SELECT min(created_at) FROM(SELECT created_at FROM outbox_active WHERE outbox_active.target=r.target AND state IN('pending','retry') UNION ALL SELECT created_at FROM dirty_set WHERE dirty_set.target=r.target AND state IN('pending','retry'))x),
 (SELECT min(terminal_at) FROM receipt_terminal WHERE receipt_terminal.target=r.target),r.last_ack,r.retry_at,r.net_failures,r.event_errors,r.error_code,r.generation,r.sealed,r.epoch,_in_flight(r.slot),d.desired,
 (SELECT pid FROM pg_locks WHERE locktype='advisory' AND database=_database_oid() AND classid=1970651250::oid AND objid=0 AND objsubid=2 AND granted LIMIT 1),r.last_dispatch,
 jsonb_build_object('active_rows',b.max_rows,'active_bytes',b.max_bytes,'terminal_rows',b.max_terminal,'terminal_bytes',b.max_terminal_bytes,'pool',jsonb_build_object('min_pool_size',t.min_pool_size,'max_pool_size',t.max_pool_size,'max_inflight_batches',t.max_inflight_batches),'options',to_jsonb(t)-'host'-'port'-'cred'-'ca'-'server_name','resync_required',r.resync_required OR EXISTS(SELECT FROM resync_state WHERE target=r.target),'total_applied',r.total_applied,'total_coalesced',r.total_coalesced,'total_batches',r.total_batches,'total_reconnects',r.total_reconnects,'total_clean_deleted',(_quota_usage(r.target)->>'total_clean_deleted')::bigint,'config_errors',r.config_errors,'metrics',r.metrics,'quota',_quota_usage(r.target))
 FROM runtime r JOIN target t ON t.name=r.target CROSS JOIN database_control d JOIN budget b ON b.scope=r.target WHERE ($1 IS NULL AND r.slot IS NOT NULL) OR r.target=$1 ORDER BY r.target
$$;
CREATE OR REPLACE FUNCTION redis_async.database_stats() RETURNS jsonb LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog,redis_async,pg_temp AS $$
 SELECT jsonb_build_object('state',d.desired,'generation',d.generation,'sealed',d.sealed,'schema_abi',d.schema_abi,'retention',jsonb_build_object('applied',coalesce((SELECT applied FROM retention_policy),interval '24 hours')::text,'retired',coalesce((SELECT retired FROM retention_policy),interval '168 hours')::text),'pending',b.active-b.retry-b.dead,'retry',b.retry,'dead',b.dead,'applied',b.applied,'retired',b.retired,'active_bytes',b.bytes,'reserved_terminal_bytes',b.reserved*256,'worker_clock',_worker_clock(),'quota',_quota_usage(''),'totals',(SELECT jsonb_build_object('total_applied',sum(total_applied),'total_coalesced',sum(total_coalesced),'total_batches',sum(total_batches),'total_reconnects',sum(total_reconnects),'total_clean_deleted',(_quota_usage('')->>'total_clean_deleted')::bigint,'config_errors',sum(config_errors)) FROM runtime)) FROM database_control d CROSS JOIN budget b WHERE b.scope=''
$$;
CREATE OR REPLACE FUNCTION redis_async._metrics(j jsonb) RETURNS void LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog,redis_async,pg_temp AS $$ UPDATE runtime SET metrics=metrics||(j->'metrics') WHERE target=j->>'t' AND generation=(j->>'g')::bigint $$;
CREATE OR REPLACE FUNCTION redis_async.retire_dirty(target text,reason text) RETURNS integer LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,redis_async,pg_temp AS $$
#variable_conflict use_column
DECLARE a record;n bigint;
BEGIN
  PERFORM FROM database_control FOR UPDATE;
 IF $2 IS NULL OR $2!~'^[a-z][a-z0-9_]{0,63}$' THEN RAISE EXCEPTION 'use a short audit reason code';END IF;
 PERFORM _quota_init($1);PERFORM _paused($1);
 WITH removed AS(DELETE FROM dirty_set WHERE dirty_set.target=$1 RETURNING cost,state) SELECT count(*),coalesce(sum(cost),0)::bigint b,count(*) FILTER(WHERE state='retry')::bigint retry,count(*) FILTER(WHERE state='dead')::bigint dead INTO a FROM removed;

 PERFORM _quota_release('',a.count,a.b,0);PERFORM _quota_release($1,a.count,a.b,0);PERFORM _track('@control',0);n:=a.count;RETURN n::integer;
END
$$;

DROP FUNCTION IF EXISTS redis_async._reserve(text,integer);
CREATE OR REPLACE FUNCTION redis_async._init_budget(s text,n bigint) RETURNS void LANGUAGE plpgsql AS $$ BEGIN RETURN; END $$;
SELECT pg_catalog.pg_extension_config_dump('redis_async.quota_policy','');
SELECT pg_catalog.pg_extension_config_dump('redis_async.access_policy','');
SELECT pg_catalog.pg_extension_config_dump('redis_async.security_policy','');

SET LOCAL search_path=pg_catalog,redis_async,pg_temp;
REVOKE ALL ON ALL TABLES IN SCHEMA redis_async FROM PUBLIC;
REVOKE ALL ON ALL SEQUENCES IN SCHEMA redis_async FROM PUBLIC;
REVOKE ALL ON ALL FUNCTIONS IN SCHEMA redis_async FROM PUBLIC;
-- No cluster role is created or modified. The GUC supports a deployment-owned name.
DO $$
DECLARE sender text:=coalesce(nullif(current_setting('pg_redis_async.sender_role',true),''),'redis_async_sender');f record;
BEGIN
 IF NOT EXISTS(SELECT FROM pg_roles WHERE rolname=sender AND NOT rolcanlogin AND NOT rolsuper AND NOT rolbypassrls AND NOT rolcreaterole AND NOT rolcreatedb AND NOT rolreplication) THEN RAISE EXCEPTION 'provision a restricted NOLOGIN sender role first';END IF;
 EXECUTE format('GRANT USAGE ON SCHEMA redis_async TO %I,pg_monitor',sender);
 FOR f IN SELECT p.oid::regprocedure signature FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace WHERE n.nspname='redis_async' AND p.proname=ANY(ARRAY['_settings','_epoch','_connected','_net','_secret','_secret_update','_take','_take_batch','_evaluate','_grant_session','_seal','_db_seal','_result','_result_batch','_clean','_maintain_partitions','_has_work','_quota_init','_projector_digest','_metrics']) LOOP EXECUTE format('GRANT EXECUTE ON FUNCTION %s TO %I',f.signature,sender);END LOOP;
END
$$;
GRANT EXECUTE ON FUNCTION redis_async.stats(text),redis_async.database_stats() TO pg_monitor;

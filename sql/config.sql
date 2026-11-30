SET LOCAL search_path=pg_catalog,redis_async,pg_temp;
CREATE FUNCTION redis_async._actor() RETURNS oid LANGUAGE plpgsql STABLE SET search_path=pg_catalog,redis_async,pg_temp AS $$
#variable_conflict use_column
BEGIN
 IF coalesce((SELECT authorization_mode FROM security_policy),'session')='effective' THEN RETURN _caller_role();END IF;
 RETURN SESSION_USER::regrole::oid;
END
$$;
CREATE FUNCTION redis_async._projector_digest(f oid) RETURNS text LANGUAGE sql STABLE SET search_path=pg_catalog AS $$
 SELECT encode(sha256(convert_to(jsonb_build_object('body',prosrc,'binary',probin,'language',(SELECT lanname FROM pg_language WHERE oid=prolang),'config',proconfig,'arguments',pg_get_function_identity_arguments(oid),'result',pg_get_function_result(oid),'stable',provolatile,'definer',prosecdef)::text,'UTF8')),'hex') FROM pg_proc WHERE oid=$1
$$;
CREATE FUNCTION redis_async._limits(s text) RETURNS SETOF redis_async.quota_policy LANGUAGE sql STABLE SET search_path=pg_catalog,redis_async,pg_temp AS $$
 SELECT * FROM quota_policy WHERE scope=s
 UNION ALL SELECT s,CASE WHEN s='' THEN 262144 ELSE 65536 END,CASE WHEN s='' THEN 402653184 ELSE 100663296 END,CASE WHEN s='' THEN 1048576 ELSE 262144 END,CASE WHEN s='' THEN 268435456 ELSE 67108864 END,coalesce((SELECT overflow FROM quota_policy WHERE scope=''),'backpressure'),coalesce((SELECT minimum_retention FROM quota_policy WHERE scope=''),interval '1 minute') WHERE NOT EXISTS(SELECT FROM quota_policy WHERE scope=s)
$$;
CREATE FUNCTION redis_async._quota_init(scp text DEFAULT NULL) RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,redis_async,pg_temp AS $$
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
CREATE FUNCTION redis_async._admission(t text,p text,who oid) RETURNS redis_async.projector LANGUAGE plpgsql SET search_path=pg_catalog,redis_async,pg_temp AS $$
#variable_conflict use_column
DECLARE v redis_async.projector;
BEGIN
 PERFORM FROM target WHERE name=t AND NOT retired FOR KEY SHARE;
 IF NOT FOUND THEN RAISE EXCEPTION 'unknown or retired target';END IF;
 SELECT a.* INTO v FROM projector a JOIN policy z ON z.id=a.policy WHERE a.name=p AND a.version IS NOT NULL AND t=ANY(z.targets) AND EXISTS(SELECT FROM pg_roles r WHERE r.rolname=ANY(z.roles) AND pg_has_role(who,r.oid,'USAGE')) FOR SHARE OF a;
 IF NOT FOUND THEN RAISE EXCEPTION 'projector or target not authorized' USING ERRCODE='42501';END IF;RETURN v;
END
$$;
-- Masks: active rows=1, active bytes=2, terminal slots=4. A failed pair
-- retains neither scope's reservation, even if the other scope admitted it.
CREATE FUNCTION redis_async._reserve_pair(t text,n bigint,b bigint,r bigint) RETURNS integer[] LANGUAGE plpgsql SET search_path=pg_catalog,redis_async,pg_temp AS $$
#variable_conflict use_column
DECLARE db_mask integer;target_mask integer;
BEGIN
 db_mask:=_quota_try_reserve('',n,b,r);
 target_mask:=_quota_try_reserve(t,n,b,r);
 IF db_mask<>0 OR target_mask<>0 THEN
  IF db_mask=0 THEN PERFORM _quota_unreserve('',n,b,r);END IF;
  IF target_mask=0 THEN PERFORM _quota_unreserve(t,n,b,r);END IF;
 END IF;
 RETURN ARRAY[db_mask,target_mask];
END
$$;
CREATE FUNCTION redis_async._admit(t text,n bigint,b bigint,r bigint) RETURNS boolean LANGUAGE plpgsql SET search_path=pg_catalog,redis_async,pg_temp AS $$
#variable_conflict use_column
DECLARE masks integer[];q quota_policy;dbq quota_policy;trimmed integer;trim_budget integer;
BEGIN
 masks:=_reserve_pair(t,n,b,r);
 IF masks=ARRAY[0,0] THEN RETURN true;END IF;
 SELECT * INTO q FROM _limits(t);SELECT * INTO dbq FROM _limits('');
 IF r>0 AND ((masks[1]|masks[2])&3)=0 AND
    (masks[1]=0 OR dbq.overflow='evict_oldest_applied') AND
    (masks[2]=0 OR q.overflow='evict_oldest_applied') THEN
  -- The exception block is a savepoint: a failed retry must roll back every
  -- speculative deletion, ledger debit, state change and private quota credit.
  BEGIN
   trim_budget:=least(greatest(r,64),1000)::integer;
   trimmed:=_trim_applied(t,trim_budget);
   masks:=_reserve_pair(t,n,b,r);
   IF masks=ARRAY[0,0] THEN RETURN true;END IF;
   -- Other targets cannot free this target's terminal quota. Global fallback
   -- requires DB-only terminal pressure after local trim has satisfied target.
   -- Both steps share one budget; passing scopes do not authorize eviction.
   IF masks=ARRAY[4,0] AND
      dbq.overflow='evict_oldest_applied' AND trimmed<trim_budget THEN
    PERFORM _trim_applied(NULL,trim_budget-trimmed);
    masks:=_reserve_pair(t,n,b,r);
    IF masks=ARRAY[0,0] THEN RETURN true;END IF;
   END IF;
   RAISE EXCEPTION 'speculative admission did not succeed' USING ERRCODE='PRA01';
  EXCEPTION WHEN SQLSTATE 'PRA01' THEN NULL;
  END;
  -- Re-evaluate after abort restores credits and concurrent capacity may have
  -- changed. Never decide fail-open using masks from the rolled-back block.
  masks:=_reserve_pair(t,n,b,r);
  IF masks=ARRAY[0,0] THEN RETURN true;END IF;
 END IF;
 -- Passing scopes do not choose the failure policy. All still-failing scopes
 -- must allow omission; a strict or exhausted eviction scope rejects the write.
 IF (masks[1]=0 OR dbq.overflow='fail_open_resync') AND
    (masks[2]=0 OR q.overflow='fail_open_resync') THEN
  INSERT INTO resync_state(target) SELECT t WHERE NOT EXISTS(SELECT FROM runtime WHERE target=t AND resync_required) AND NOT EXISTS(SELECT FROM resync_state WHERE target=t) ON CONFLICT DO NOTHING;
  PERFORM _track('@control',0); RETURN false;
 END IF;
 RAISE EXCEPTION 'queue capacity exhausted' USING ERRCODE='53000',
  DETAIL=format('capacity failure masks: database=%s, target=%s',masks[1],masks[2]);
END
$$;
CREATE FUNCTION redis_async.mark_dirty_batch(target text,projector text,logical_keys text[]) RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,redis_async,pg_temp AS $$
#variable_conflict use_column
DECLARE p redis_async.projector; n bigint; b bigint; added text[];
BEGIN
 IF coalesce(cardinality($3),0) NOT BETWEEN 1 AND 1024 OR array_ndims($3)<>1 OR EXISTS(SELECT FROM unnest($3) k WHERE k IS NULL OR octet_length(k) NOT BETWEEN 1 AND 1024) THEN RAISE EXCEPTION 'expected 1..1024 valid keys';END IF;
 LOCK TABLE outbox_active,dirty_set IN ROW EXCLUSIVE MODE;
 SELECT * INTO p FROM _admission($1,$2,_actor());PERFORM _quota_init($1);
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
CREATE FUNCTION redis_async.mark_dirty(target text,projector text,logical_key text) RETURNS void LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog,redis_async,pg_temp AS $$ SELECT mark_dirty_batch($1,$2,ARRAY[$3]) $$;
CREATE FUNCTION redis_async.set_target_options(target text,options jsonb) RETURNS redis_async.control_token LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,redis_async,pg_temp AS $$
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
CREATE FUNCTION redis_async.set_overflow_policy(target text,policy text,minimum_retention interval DEFAULT interval '1 minute') RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,redis_async,pg_temp AS $$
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
CREATE FUNCTION redis_async.acknowledge_resync(target text) RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,redis_async,pg_temp AS $$
#variable_conflict use_column
BEGIN
 PERFORM _paused($1);DELETE FROM resync_state WHERE target=$1;UPDATE runtime SET resync_required=false,error_code=NULL WHERE runtime.target=$1;PERFORM _track('@control',0);
END
$$;
CREATE FUNCTION redis_async.set_security_policy(authorization_mode text DEFAULT 'session',receipt_privacy text DEFAULT 'unknown') RETURNS void LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog,redis_async,pg_temp AS $$
 INSERT INTO security_policy VALUES(true,$1,$2) ON CONFLICT(singleton) DO UPDATE SET authorization_mode=excluded.authorization_mode,receipt_privacy=excluded.receipt_privacy;
 SELECT _track('@control',0)
$$;
CREATE FUNCTION redis_async.grant_receipt_reader(role_name text,enabled boolean DEFAULT true) RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,redis_async,pg_temp AS $$
#variable_conflict use_column
BEGIN
 IF NOT EXISTS(SELECT FROM pg_roles WHERE rolname=$1) OR $2 IS NULL THEN RAISE EXCEPTION 'invalid reader role';END IF;
 INSERT INTO access_policy VALUES($1,$2) ON CONFLICT(role_name) DO UPDATE SET read_all=excluded.read_all;
END
$$;
CREATE FUNCTION redis_async.set_projector_guard(name text,version text,mode text) RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,redis_async,pg_temp AS $$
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
CREATE FUNCTION redis_async._account_insert() RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog,redis_async,pg_temp AS $$
#variable_conflict use_column
DECLARE a record;
BEGIN
 FOR a IN SELECT target,count(*) FILTER(WHERE state='retry')::bigint r,count(*) FILTER(WHERE state='dead')::bigint d,count(*) FILTER(WHERE state='applied')::bigint a,count(*) FILTER(WHERE state='retired')::bigint x,count(*)::bigint n FROM new_rows GROUP BY target ORDER BY target LOOP
  PERFORM _quota_state('',a.r,a.d,a.a,a.x,CASE WHEN TG_TABLE_NAME='dirty_set' THEN a.n ELSE 0 END);
  PERFORM _quota_state(a.target,a.r,a.d,a.a,a.x,CASE WHEN TG_TABLE_NAME='dirty_set' THEN a.n ELSE 0 END);
 END LOOP;
 IF TG_TABLE_NAME='receipt_terminal' THEN
  PERFORM _receipt_notice(target,array_agg(seq)) FROM new_rows GROUP BY target;
  INSERT INTO terminal_partition_inserts(day,target,applied,retired)
  SELECT (terminal_at AT TIME ZONE 'UTC')::date,target,count(*) FILTER(WHERE state='applied'),count(*) FILTER(WHERE state='retired') FROM new_rows GROUP BY 1,2 ORDER BY 1,2
  ON CONFLICT(day,target) DO UPDATE SET applied=terminal_partition_inserts.applied+excluded.applied,retired=terminal_partition_inserts.retired+excluded.retired;
 END IF;RETURN NULL;
END
$$;
CREATE FUNCTION redis_async._account_delete() RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog,redis_async,pg_temp AS $$
#variable_conflict use_column
DECLARE a record;
BEGIN
 FOR a IN SELECT target,count(*) FILTER(WHERE state='retry')::bigint r,count(*) FILTER(WHERE state='dead')::bigint d,count(*) FILTER(WHERE state='applied')::bigint a,count(*) FILTER(WHERE state='retired')::bigint x,count(*)::bigint n FROM old_rows GROUP BY target ORDER BY target LOOP
  PERFORM _quota_state('',-a.r,-a.d,-a.a,-a.x,CASE WHEN TG_TABLE_NAME='dirty_set' THEN -a.n ELSE 0 END);
  PERFORM _quota_state(a.target,-a.r,-a.d,-a.a,-a.x,CASE WHEN TG_TABLE_NAME='dirty_set' THEN -a.n ELSE 0 END);
 END LOOP;
 IF TG_TABLE_NAME='receipt_terminal' THEN
  PERFORM _receipt_notice(target,array_agg(seq)) FROM old_rows GROUP BY target;
  INSERT INTO terminal_partition_deletes(day,target,writer,applied,retired)
  SELECT (terminal_at AT TIME ZONE 'UTC')::date,target,_ledger_slot(),count(*) FILTER(WHERE state='applied'),count(*) FILTER(WHERE state='retired') FROM old_rows GROUP BY 1,2 ORDER BY 1,2
  ON CONFLICT(day,target,writer) DO UPDATE SET applied=terminal_partition_deletes.applied+excluded.applied,retired=terminal_partition_deletes.retired+excluded.retired;
 END IF;RETURN NULL;
END
$$;
CREATE FUNCTION redis_async._account_update() RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog,redis_async,pg_temp AS $$
#variable_conflict use_column
DECLARE a record;
BEGIN
 IF TG_TABLE_NAME='outbox_active' THEN
  PERFORM _receipt_notice(n.target,array_agg(n.seq)) FROM new_rows n JOIN old_rows o USING(target,seq)
  WHERE (n.state='dead')<>(o.state='dead') GROUP BY n.target;
 END IF;
 FOR a IN WITH changes AS(SELECT target,state,1::bigint n FROM new_rows UNION ALL SELECT target,state,-1::bigint n FROM old_rows)
 SELECT target,coalesce(sum(n) FILTER(WHERE state='retry'),0)::bigint r,coalesce(sum(n) FILTER(WHERE state='dead'),0)::bigint d,coalesce(sum(n) FILTER(WHERE state='applied'),0)::bigint a,coalesce(sum(n) FILTER(WHERE state='retired'),0)::bigint x FROM changes GROUP BY target ORDER BY target LOOP
  PERFORM _quota_state('',a.r,a.d,a.a,a.x,0);PERFORM _quota_state(a.target,a.r,a.d,a.a,a.x,0);
 END LOOP;
 IF TG_TABLE_NAME='receipt_terminal' THEN
  FOR a IN WITH changes AS(SELECT terminal_at,target,state,1::bigint n FROM new_rows UNION ALL SELECT terminal_at,target,state,-1::bigint n FROM old_rows)
  SELECT (terminal_at AT TIME ZONE 'UTC')::date AS day,target,coalesce(sum(n) FILTER(WHERE state='applied'),0)::bigint a,coalesce(sum(n) FILTER(WHERE state='retired'),0)::bigint r FROM changes GROUP BY 1,2 ORDER BY 1,2 LOOP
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

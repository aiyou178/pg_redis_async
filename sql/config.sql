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
 UNION ALL SELECT s,CASE WHEN s='' THEN 262144 ELSE 65536 END,CASE WHEN s='' THEN 402653184 ELSE 100663296 END,CASE WHEN s='' THEN 1048576 ELSE 262144 END,CASE WHEN s='' THEN 268435456 ELSE 67108864 END,'backpressure',interval '1 minute' WHERE NOT EXISTS(SELECT FROM quota_policy WHERE scope=s)
$$;
CREATE FUNCTION redis_async._quota_init(scp text DEFAULT NULL) RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,redis_async,pg_temp AS $$
#variable_conflict use_column
DECLARE s text; q quota_policy; n bigint; b bigint; t bigint; states record;totals jsonb;unready text[];all_scopes boolean;
BEGIN
 IF _quota_ready('') AND (scp IS NULL OR _quota_ready(scp)) THEN RETURN;END IF;
 PERFORM pg_advisory_xact_lock(1970651253,0);
 LOCK TABLE outbox_active,dirty_set,receipt_terminal IN SHARE ROW EXCLUSIVE MODE;
 SELECT array_agg(name) INTO unready FROM target WHERE NOT _quota_ready(name);
 all_scopes:=NOT _quota_ready('');
 WITH rows AS(
  SELECT target,cost,state,1::bigint active,1::bigint receipt,0::bigint dirty,1::bigint weight FROM outbox_active WHERE all_scopes OR target=ANY(unready)
  UNION ALL SELECT target,cost,state,1,0,1,1 FROM dirty_set WHERE all_scopes OR target=ANY(unready)
  UNION ALL SELECT target,0,'applied',0,applied,0,applied FROM terminal_partition_counts WHERE all_scopes OR target=ANY(unready)
  UNION ALL SELECT target,0,'retired',0,retired,0,retired FROM terminal_partition_counts WHERE all_scopes OR target=ANY(unready)),
 grouped AS(SELECT coalesce(target,'') scope,sum(active) n,sum(cost) b,sum(receipt) t,coalesce(sum(weight) FILTER(WHERE state='retry'),0) retry,coalesce(sum(weight) FILTER(WHERE state='dead'),0) dead,coalesce(sum(weight) FILTER(WHERE state='applied'),0) applied,coalesce(sum(weight) FILTER(WHERE state='retired'),0) retired,sum(dirty) dirty FROM rows GROUP BY GROUPING SETS((target),()))
 SELECT jsonb_object_agg(scope,to_jsonb(g)) INTO totals FROM grouped g;
 FOR s IN SELECT '' UNION ALL SELECT name FROM target ORDER BY 1 LOOP
  IF _quota_ready(s) THEN CONTINUE;END IF;
  SELECT coalesce((totals->s->>'n')::bigint,0),coalesce((totals->s->>'b')::bigint,0),coalesce((totals->s->>'t')::bigint,0) INTO n,b,t;
  SELECT coalesce((totals->s->>'retry')::bigint,0) retry,coalesce((totals->s->>'dead')::bigint,0) dead,coalesce((totals->s->>'applied')::bigint,0) applied,coalesce((totals->s->>'retired')::bigint,0) retired,coalesce((totals->s->>'dirty')::bigint,0) dirty INTO states;
  SELECT * INTO q FROM _limits(s);
  PERFORM _quota_seed(s,n,b,t,q.active_rows,q.active_bytes,least(q.terminal_rows,q.terminal_bytes/256));
  PERFORM _quota_seed_states(s,states.retry,states.dead,states.applied,states.retired,states.dirty);
 END LOOP;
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
CREATE FUNCTION redis_async._admit(t text,n bigint,b bigint,r bigint) RETURNS boolean LANGUAGE plpgsql SET search_path=pg_catalog,redis_async,pg_temp AS $$
#variable_conflict use_column
DECLARE db_ok boolean; target_ok boolean; q quota_policy;
BEGIN
 SELECT * INTO q FROM _limits(t);
 db_ok:=_quota_reserve('',n,b,r);
 IF db_ok THEN target_ok:=_quota_reserve(t,n,b,r);END IF;
 IF db_ok AND target_ok THEN RETURN true;END IF;
 IF db_ok THEN PERFORM _quota_release('',n,b,r);END IF;
 IF r>0 AND (q.overflow='evict_oldest_applied' OR EXISTS(SELECT FROM _limits('') WHERE overflow='evict_oldest_applied')) THEN
  PERFORM _trim_applied(t,10000);
  db_ok:=_quota_reserve('',n,b,r);target_ok:=false;
  IF db_ok THEN target_ok:=_quota_reserve(t,n,b,r);END IF;
  IF db_ok AND target_ok THEN RETURN true;END IF;
  IF db_ok THEN PERFORM _quota_release('',n,b,r);END IF;
 END IF;
 IF q.overflow='fail_open_resync' OR EXISTS(SELECT FROM _limits('') WHERE overflow='fail_open_resync') THEN
  INSERT INTO resync_state(target) SELECT t WHERE NOT EXISTS(SELECT FROM runtime WHERE target=t AND resync_required) AND NOT EXISTS(SELECT FROM resync_state WHERE target=t) ON CONFLICT DO NOTHING;
  PERFORM _track('@control',0); RETURN false;
 END IF;
 RAISE EXCEPTION 'queue capacity exhausted' USING ERRCODE='53000';
END
$$;
CREATE FUNCTION redis_async.mark_dirty_batch(target text,projector text,logical_keys text[]) RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,redis_async,pg_temp AS $$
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
CREATE FUNCTION redis_async.mark_dirty(target text,projector text,logical_key text) RETURNS void LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog,redis_async,pg_temp AS $$ SELECT mark_dirty_batch($1,$2,ARRAY[$3]) $$;
CREATE FUNCTION redis_async.set_target_options(target text,options jsonb) RETURNS redis_async.control_token LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,redis_async,pg_temp AS $$
#variable_conflict use_column
DECLARE k text;v jsonb;
BEGIN
 IF jsonb_typeof($2)<>'object' OR $2='{}'::jsonb THEN RAISE EXCEPTION 'options must be a nonempty object';END IF;
 PERFORM FROM database_control FOR UPDATE;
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
 IF $1 IS NOT NULL AND NOT EXISTS(SELECT FROM redis_async.target WHERE name=$1 AND NOT retired) THEN RAISE EXCEPTION 'unknown target';END IF;
 PERFORM FROM database_control FOR UPDATE;SELECT * INTO q FROM _limits(coalesce($1,''));
 INSERT INTO quota_policy VALUES(q.scope,q.active_rows,q.active_bytes,q.terminal_rows,q.terminal_bytes,$2,$3) ON CONFLICT(scope) DO UPDATE SET overflow=excluded.overflow,minimum_retention=excluded.minimum_retention;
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

-- AFTER triggers observe only actual row changes, avoiding duplicated accounting
-- when PostgreSQL re-evaluates an UPDATE target list under EvalPlanQual.
CREATE FUNCTION redis_async._count_terminal(d date,t text,a bigint,r bigint) RETURNS void LANGUAGE plpgsql SET search_path=pg_catalog,redis_async,pg_temp AS $$
#variable_conflict use_column
BEGIN
 IF a<0 OR r<0 THEN
  UPDATE terminal_partition_counts SET applied=applied+a,retired=retired+r WHERE day=d AND target=t;
  IF NOT FOUND THEN RAISE EXCEPTION 'missing terminal partition accounting';END IF;
 ELSE
  INSERT INTO terminal_partition_counts(day,target,applied,retired) VALUES(d,t,a,r) ON CONFLICT(day,target) DO UPDATE SET applied=terminal_partition_counts.applied+excluded.applied,retired=terminal_partition_counts.retired+excluded.retired;
 END IF;
END
$$;
CREATE FUNCTION redis_async._account_state() RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog,redis_async,pg_temp AS $$
#variable_conflict use_column
DECLARE old_s text;new_s text;t text;r bigint;d bigint;a bigint;x bigint;k bigint:=0;
BEGIN
 IF TG_OP<>'INSERT' THEN old_s:=OLD.state;t:=OLD.target;END IF;
 IF TG_OP<>'DELETE' THEN new_s:=NEW.state;t:=NEW.target;END IF;
 r:=coalesce((new_s='retry')::int,0)-coalesce((old_s='retry')::int,0);
 d:=coalesce((new_s='dead')::int,0)-coalesce((old_s='dead')::int,0);
 a:=coalesce((new_s='applied')::int,0)-coalesce((old_s='applied')::int,0);
 x:=coalesce((new_s='retired')::int,0)-coalesce((old_s='retired')::int,0);
 IF TG_TABLE_NAME='dirty_set' THEN k:=CASE TG_OP WHEN 'INSERT' THEN 1 WHEN 'DELETE' THEN -1 ELSE 0 END;END IF;
 IF r<>0 OR d<>0 OR a<>0 OR x<>0 OR k<>0 THEN PERFORM _quota_state('',r,d,a,x,k);PERFORM _quota_state(t,r,d,a,x,k);END IF;
 IF TG_TABLE_NAME NOT IN ('outbox_active','dirty_set') THEN
  IF TG_OP<>'INSERT' THEN PERFORM _count_terminal((OLD.terminal_at AT TIME ZONE 'UTC')::date,OLD.target,-(OLD.state='applied')::int,-(OLD.state='retired')::int);END IF;
  IF TG_OP<>'DELETE' THEN PERFORM _count_terminal((NEW.terminal_at AT TIME ZONE 'UTC')::date,NEW.target,(NEW.state='applied')::int,(NEW.state='retired')::int);END IF;
 END IF;
 RETURN NULL;
END
$$;
CREATE TRIGGER account_outbox_state AFTER INSERT OR UPDATE OR DELETE ON redis_async.outbox_active FOR EACH ROW EXECUTE FUNCTION redis_async._account_state();
CREATE TRIGGER account_dirty_state AFTER INSERT OR UPDATE OR DELETE ON redis_async.dirty_set FOR EACH ROW EXECUTE FUNCTION redis_async._account_state();
CREATE TRIGGER account_terminal_state AFTER INSERT OR UPDATE OR DELETE ON redis_async.receipt_terminal FOR EACH ROW EXECUTE FUNCTION redis_async._account_state();

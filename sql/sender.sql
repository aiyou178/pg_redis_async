SET LOCAL search_path=pg_catalog,redis_async,pg_temp;
CREATE FUNCTION redis_async._settings() RETURNS jsonb LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog,redis_async,pg_temp AS $$
 SELECT jsonb_build_object('schema_abi',d.schema_abi,'desired',d.desired,'generation',d.generation,'sealed',d.sealed,'reload',d.reload_generation,'targets',coalesce((SELECT jsonb_agg(
 (to_jsonb(t)-'retired'-'retirement_reason'-'name'-'server_name')||jsonb_build_object('name',t.name,'server',t.server_name,'slot',r.slot,'gen',r.generation,'epoch',r.epoch,'may_write',r.writer_epoch>r.sealed_epoch,'sealed',r.sealed,'active',r.enabled AND d.desired='active','ready',r.retry_at IS NULL OR r.retry_at<=statement_timestamp(),'fence','__pg_redis_async:'||d.instance||':'||_database_oid()||':'||t.name,'token_prefix',d.fence_started) ORDER BY r.slot)
 FROM target t JOIN runtime r ON r.target=t.name WHERE NOT t.retired),'[]')) FROM database_control d
$$;
CREATE FUNCTION redis_async._epoch(j jsonb) RETURNS bigint LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog,redis_async,pg_temp SET synchronous_commit=on AS $$
 UPDATE runtime SET epoch=epoch+1,last_dispatch=clock_timestamp(),total_reconnects=total_reconnects+1 WHERE target=j->>'t' AND generation=(j->>'g')::bigint AND slot IS NOT NULL RETURNING epoch
$$;
CREATE FUNCTION redis_async._secret_update(j jsonb) RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,redis_async,pg_temp AS $$
#variable_conflict use_column
BEGIN
 UPDATE runtime SET secret_digest=j->>'digest',sealed=CASE WHEN NOT enabled AND sealed=generation AND writer_epoch=sealed_epoch THEN generation+1 ELSE sealed END,generation=generation+1,retry_at=NULL WHERE target=j->>'t' AND generation=(j->>'g')::bigint AND secret_digest IS DISTINCT FROM j->>'digest';
 IF FOUND THEN PERFORM _track('@control',0);RETURN true;END IF;
 RETURN EXISTS(SELECT FROM runtime WHERE target=j->>'t' AND generation=(j->>'g')::bigint AND secret_digest=j->>'digest');
END
$$;
CREATE FUNCTION redis_async._secret(j jsonb) RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,redis_async,pg_temp AS $$
BEGIN
 PERFORM _secret_update(j);
END
$$;
CREATE FUNCTION redis_async._grant_session(j jsonb) RETURNS boolean LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog,redis_async,pg_temp AS $$
 UPDATE runtime SET writer_epoch=epoch WHERE target=j->>'t' AND generation=(j->>'g')::bigint AND epoch=(j->>'epoch')::bigint AND enabled AND EXISTS(SELECT FROM database_control WHERE desired='active') RETURNING true
$$;
CREATE FUNCTION redis_async._seal(j jsonb) RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,redis_async,pg_temp AS $$
BEGIN
 UPDATE runtime SET sealed=generation,sealed_epoch=epoch,retry_at=NULL,error_code=NULL WHERE target=j->>'t' AND generation=(j->>'g')::bigint AND epoch=(j->>'epoch')::bigint AND (NOT enabled OR EXISTS(SELECT FROM database_control WHERE desired<>'active'));
 IF NOT FOUND THEN RETURN false;END IF;PERFORM _track('@control',0);RETURN true;
END
$$;
CREATE FUNCTION redis_async._db_seal(g bigint) RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,redis_async,pg_temp AS $$
BEGIN
 UPDATE database_control SET sealed=g WHERE generation=g AND desired<>'active' AND NOT EXISTS(SELECT FROM runtime WHERE slot IS NOT NULL AND sealed<>generation);
 IF NOT FOUND THEN RETURN false;END IF;PERFORM _track('@control',0);RETURN true;
END
$$;
CREATE FUNCTION redis_async._connected(j jsonb) RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,redis_async,pg_temp AS $$
BEGIN
 -- A cold witness is persisted in Redis alongside bootstrap, so losing its
 -- reply cannot hide cache loss on the next connection. Reconnect and resync
 -- acknowledgement retain cache_bootstrap and never create a new alert alone.
 UPDATE runtime SET resync_required=resync_required OR writer_epoch>0 OR total_applied>0,cache_bootstrap=j->>'bootstrap_witness',metrics=jsonb_set(metrics,'{cache_cold_events_total}',to_jsonb(coalesce((metrics->>'cache_cold_events_total')::bigint,0)+1))
 WHERE target=j->>'t' AND generation=(j->>'g')::bigint AND epoch=(j->>'epoch')::bigint AND j->>'bootstrap_witness' IS NOT NULL AND cache_bootstrap IS DISTINCT FROM j->>'bootstrap_witness';
 PERFORM _net(j);
END
$$;
CREATE FUNCTION redis_async._net(j jsonb) RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,redis_async,pg_temp AS $$
#variable_conflict use_column
DECLARE due timestamptz;
BEGIN
 UPDATE runtime SET net_failures=CASE WHEN j->>'err' IS NULL THEN 0 ELSE least(net_failures+1,30) END,total_failures=total_failures+(j->>'err' IS NOT NULL)::int,error_code=j->>'err',retry_at=CASE WHEN j->>'err' IS NOT NULL THEN clock_timestamp()+make_interval(secs=>least(30,0.1*power(2,least(net_failures,9)))*(0.8+0.4*random())) END,last_dispatch=clock_timestamp() WHERE target=j->>'t' AND generation=(j->>'g')::bigint RETURNING retry_at INTO due;
 IF NOT FOUND THEN RETURN;END IF;
 UPDATE outbox_active SET state='retry',total_attempts=total_attempts+1,reason=j->>'err',next_attempt_at=due WHERE target=j->>'t' AND seq IN(SELECT jsonb_array_elements_text(coalesce(j->'ids','[]'))::bigint) AND state IN ('pending','retry') AND due IS NOT NULL;
 PERFORM _track('@ack',0);
END
$$;
-- This selector can see thousands of new rows immediately after ANALYZE saw
-- an empty queue. Prefer the turn and identity indexes even with that estimate.
-- The final sorts operate on at most 256 candidates per source. PostgreSQL
-- restores the caller's planner settings before running any projector.
CREATE FUNCTION redis_async._take_batch(j jsonb,max_rows integer DEFAULT 128,max_keys integer DEFAULT 32)
RETURNS jsonb LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog,redis_async,pg_temp
SET enable_seqscan=off SET enable_sort=off SET enable_incremental_sort=off SET jit=off AS $$
 WITH receipt_head AS MATERIALIZED(
 SELECT a.target,a.seq,a.projector,a.version,a.revision,a.policy,a.logical_key,0::bigint dirty_gen,greatest(a.created_at,a.next_attempt_at) turn_at,a.created_at FROM outbox_active a WHERE a.target=j->>'t' AND state IN('pending','retry') AND next_attempt_at<=statement_timestamp()
 AND NOT (jsonb_build_array(a.projector,a.logical_key)::text=ANY(ARRAY(SELECT jsonb_array_elements_text(coalesce(j->'exclude','[]')))))
 AND a.revision <= coalesce((
   SELECT b.revision FROM outbox_active b
   WHERE (b.target,b.projector,b.logical_key)=(a.target,a.projector,a.logical_key)
     AND b.state IN('pending','retry') ORDER BY b.revision LIMIT 1),a.revision)
 AND a.revision <= coalesce((
   SELECT CASE WHEN b.state IN('pending','retry') THEN b.revision END FROM dirty_set b
   WHERE (b.target,b.projector,b.logical_key)=(a.target,a.projector,a.logical_key)),a.revision)
 ORDER BY turn_at,seq LIMIT 256),
 dirty_head AS MATERIALIZED(
 SELECT a.target,NULL::bigint seq,a.projector,a.version,a.revision,a.policy,a.logical_key,a.dirty_gen,greatest(a.created_at,a.last_served_at,a.next_attempt_at) turn_at,a.created_at FROM dirty_set a WHERE a.target=j->>'t' AND state IN('pending','retry') AND next_attempt_at<=statement_timestamp()
 AND NOT (jsonb_build_array(a.projector,a.logical_key)::text=ANY(ARRAY(SELECT jsonb_array_elements_text(coalesce(j->'exclude','[]')))))
 AND a.revision <= coalesce((
   SELECT b.revision FROM outbox_active b
   WHERE (b.target,b.projector,b.logical_key)=(a.target,a.projector,a.logical_key)
     AND b.state IN('pending','retry') ORDER BY b.revision LIMIT 1),a.revision)
 ORDER BY turn_at,projector,logical_key LIMIT 256),
 candidates AS(SELECT * FROM receipt_head UNION ALL SELECT * FROM dirty_head),
 head AS MATERIALIZED(SELECT a.* FROM candidates a JOIN runtime r ON r.target=a.target CROSS JOIN database_control d WHERE r.enabled AND r.generation=(j->>'g')::bigint AND d.desired='active'),
 identities AS(SELECT projector,logical_key,min(turn_at) due FROM head GROUP BY projector,logical_key ORDER BY due,projector,logical_key LIMIT least(greatest(max_keys,1),128)),
 ranked AS(SELECT h.*,first_value(revision) OVER ordering first_revision,first_value(policy) OVER ordering first_policy
 FROM head h JOIN identities USING(projector,logical_key) WINDOW ordering AS(PARTITION BY projector,logical_key ORDER BY revision,created_at,seq NULLS LAST,policy)),
 selected AS(SELECT * FROM ranked WHERE (revision,policy)=(first_revision,first_policy) ORDER BY turn_at,projector,logical_key,seq NULLS LAST LIMIT least(greatest(max_rows,1),1024)),
 grouped AS(SELECT target,projector,version,revision,policy,logical_key,coalesce(jsonb_agg(seq ORDER BY seq) FILTER(WHERE seq IS NOT NULL),'[]') ids,max(dirty_gen) dirty_gen,min(created_at) created_at,min(turn_at) turn_at FROM selected GROUP BY target,projector,version,revision,policy,logical_key)
 SELECT coalesce(jsonb_agg(jsonb_build_object('ids',a.ids,'identity',jsonb_build_array(a.projector,a.logical_key)::text,'projector',a.projector,'key',a.logical_key,'dirty_gen',a.dirty_gen,'revision',a.revision,'created_at',a.created_at,'sig',v.signature,'digest',v.digest,'digest_mode',v.digest_mode,'ctx',jsonb_build_object('target',a.target,'version',a.version),'prefixes',p.prefixes,'caps',v.capabilities,'scripts',coalesce((SELECT jsonb_object_agg(s.name||'@'||s.version,jsonb_build_object('compiled',s.compiled,'prefixes',s.prefixes)) FROM script s WHERE s.name||'@'||s.version=ANY(v.scripts)),'{}')) ORDER BY a.turn_at,a.projector,a.logical_key),'[]') FROM grouped a JOIN projector_version v ON (v.name,v.version)=(a.projector,a.version) JOIN policy p ON p.id=a.policy
$$;
CREATE FUNCTION redis_async._take(j jsonb) RETURNS jsonb LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog,redis_async,pg_temp AS $$ SELECT _take_batch($1,128,1)->0 $$;
-- INVOKER, READ ONLY transaction is established by the native sender. Each call
-- has its own PL/pgSQL exception subtransaction and structured diagnostics.
CREATE FUNCTION redis_async._evaluate(j jsonb) RETURNS jsonb LANGUAGE plpgsql SET search_path=pg_catalog AS $$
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
CREATE FUNCTION redis_async._ensure_terminal_partition(at timestamptz DEFAULT clock_timestamp()) RETURNS void LANGUAGE plpgsql SET search_path=pg_catalog,redis_async,pg_temp AS $$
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
CREATE FUNCTION redis_async._finish_at(t text,ids bigint[],s text,why text,at timestamptz) RETURNS integer LANGUAGE plpgsql SET search_path=pg_catalog,redis_async,pg_temp AS $$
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
CREATE FUNCTION redis_async._finish(t text,ids bigint[],s text,why text) RETURNS integer LANGUAGE sql SET search_path=pg_catalog,redis_async,pg_temp AS $$ SELECT _finish_at(t,ids,s,why,clock_timestamp()) $$;
CREATE FUNCTION redis_async._result_batch(j jsonb) RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,redis_async,pg_temp AS $$
#variable_conflict use_column
DECLARE u jsonb;w jsonb;e text;max_attempts int;lat double precision;bucket text;done bigint:=0;coalesced bigint:=0;events bigint:=0;configs bigint:=0;last_error text;hist jsonb:='{}';
 batch_target text:=j->>'t';at timestamptz:=clock_timestamp();released_bytes bigint:=0;dirty_removed record;
BEGIN
 PERFORM _quota_init(j->>'t');
 PERFORM FROM runtime WHERE target=j->>'t' AND generation=(j->>'g')::bigint AND epoch=(j->>'epoch')::bigint FOR UPDATE;
 IF NOT FOUND THEN RETURN;END IF;
 SELECT t.max_event_attempts INTO max_attempts FROM target t WHERE name=j->>'t';
 IF EXISTS(SELECT FROM jsonb_array_elements(j->'units') unit WHERE (unit->'work'->>'dirty_gen')::bigint>0) THEN
  PERFORM d.logical_key FROM dirty_set d
  JOIN jsonb_array_elements(j->'units') u(unit)
    ON (d.projector,d.logical_key)=(u.unit->'work'->>'projector',u.unit->'work'->>'key')
  WHERE d.target=batch_target AND (u.unit->'work'->>'dirty_gen')::bigint>0
  ORDER BY d.projector,d.logical_key FOR UPDATE OF d;
 END IF;
 IF j->>'target_error' IS NOT NULL THEN PERFORM _net(j||jsonb_build_object('err',j->>'target_error','ids','[]'::jsonb));END IF;
 IF EXISTS(SELECT FROM jsonb_array_elements(j->'units') unit WHERE unit->>'error' IS NULL AND jsonb_array_length(unit->'work'->'ids')>0) THEN
  PERFORM _ensure_terminal_partition(at);
  WITH exact AS MATERIALIZED (
   SELECT id::bigint seq,ordinal,CASE WHEN (unit->>'noop')::boolean THEN 'noop' END reason
   FROM jsonb_array_elements(j->'units') WITH ORDINALITY AS units(unit,ordinal)
   CROSS JOIN LATERAL jsonb_array_elements_text(unit->'work'->'ids') id WHERE unit->>'error' IS NULL
  ), locked AS MATERIALIZED (
   SELECT a.target,a.seq,x.ordinal,x.reason FROM exact x JOIN outbox_active a ON a.target=batch_target AND a.seq=x.seq
   WHERE a.state IN ('pending','retry') ORDER BY a.seq FOR UPDATE OF a
  ), removed AS (
   DELETE FROM outbox_active a USING locked l WHERE (a.target,a.seq)=(l.target,l.seq)
   RETURNING a.target,a.seq,a.owner_role,a.cost,l.reason,l.ordinal
  ), proofs AS (
   INSERT INTO receipt_terminal(target,seq,owner_role,state,reason,terminal_at)
   SELECT target,seq,owner_role,'applied',reason,at FROM removed
  )
  SELECT count(*),coalesce(sum(cost),0),count(*)-count(DISTINCT ordinal) INTO done,released_bytes,coalesced FROM removed;
 END IF;
 IF EXISTS(SELECT FROM jsonb_array_elements(j->'units') unit WHERE unit->>'error' IS NULL AND (unit->'work'->>'dirty_gen')::bigint>0) THEN
  WITH served AS MATERIALIZED (
   SELECT unit->'work'->>'projector' projector,unit->'work'->>'key' logical_key,(unit->'work'->>'dirty_gen')::bigint generation
   FROM jsonb_array_elements(j->'units') unit WHERE unit->>'error' IS NULL AND (unit->'work'->>'dirty_gen')::bigint>0
  ), removed AS (
   DELETE FROM dirty_set d USING served s WHERE d.target=batch_target AND (d.projector,d.logical_key,d.dirty_gen)=(s.projector,s.logical_key,s.generation)
   RETURNING d.cost,d.dirty_gen
  )
  SELECT count(*) n,coalesce(sum(cost),0) bytes,coalesce(sum(dirty_gen-1),0) extra INTO dirty_removed FROM removed;
  UPDATE dirty_set d SET last_served_at=at FROM jsonb_array_elements(j->'units') u(unit)
  WHERE d.target=batch_target AND u.unit->>'error' IS NULL AND (u.unit->'work'->>'dirty_gen')::bigint>0
   AND (d.projector,d.logical_key)=(u.unit->'work'->>'projector',u.unit->'work'->>'key')
   AND d.dirty_gen>(u.unit->'work'->>'dirty_gen')::bigint;
  done:=done+dirty_removed.n;released_bytes:=released_bytes+dirty_removed.bytes;coalesced:=coalesced+dirty_removed.extra;
 END IF;
 IF done>0 THEN PERFORM _quota_release('',done,released_bytes,0);PERFORM _quota_release(batch_target,done,released_bytes,0);END IF;
 FOR u IN SELECT value FROM jsonb_array_elements(coalesce(j->'units','[]')) LOOP
  w:=u->'work';e:=u->>'error';
  IF e IS NULL THEN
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
CREATE FUNCTION redis_async._result(j jsonb) RETURNS void LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog,redis_async,pg_temp AS $$ SELECT _result_batch(j||jsonb_build_object('units',jsonb_build_array(jsonb_build_object('work',jsonb_build_object('ids',coalesce(j->'ids','[]'),'dirty_gen',0,'created_at',(SELECT min(created_at) FROM outbox_active WHERE target=j->>'t' AND seq IN(SELECT jsonb_array_elements_text(coalesce(j->'ids','[]'))::bigint))),'error',j->>'err','noop',false)))) $$;
CREATE FUNCTION redis_async._trim_applied(t text,n integer) RETURNS integer LANGUAGE plpgsql SET search_path=pg_catalog,redis_async,pg_temp AS $$
#variable_conflict use_column
DECLARE a record;total int:=0;
BEGIN
 FOR a IN WITH due AS(SELECT target,seq,terminal_at FROM receipt_terminal WHERE state='applied' AND terminal_at<statement_timestamp()-greatest((SELECT minimum_retention FROM _limits('')),(SELECT minimum_retention FROM _limits(receipt_terminal.target))) AND (t IS NULL OR target=t) ORDER BY terminal_at,target,seq LIMIT least(greatest(n,1),1000) FOR UPDATE SKIP LOCKED), removed AS(DELETE FROM receipt_terminal r USING due WHERE (r.target,r.seq,r.terminal_at)=(due.target,due.seq,due.terminal_at) RETURNING r.target,r.state) SELECT target,count(*) n,count(*) FILTER(WHERE state='applied')::bigint applied,count(*) FILTER(WHERE state='retired')::bigint retired FROM removed GROUP BY target ORDER BY target LOOP
  PERFORM _quota_release(a.target,0,0,a.n);PERFORM _quota_release('',0,0,a.n);PERFORM _quota_clean(a.target,a.n);PERFORM _quota_clean('',a.n);total:=total+a.n;
 END LOOP;IF total>0 THEN PERFORM _track('@eviction',-total::bigint);END IF;RETURN total;
END
$$;
CREATE FUNCTION redis_async._clean() RETURNS integer LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,redis_async,pg_temp AS $$
#variable_conflict use_column
DECLARE a record;n int:=0;k int;batch int:=coalesce(nullif(current_setting('pg_redis_async.clean_batch_size',true),'')::int,1000);budget interval:=make_interval(secs=>coalesce(nullif(current_setting('pg_redis_async.clean_budget_ms',true),'')::int,50)/1000.0);started timestamptz:=clock_timestamp();aw interval:=coalesce((SELECT applied FROM retention_policy),interval '24 hours');rw interval:=coalesce((SELECT retired FROM retention_policy),interval '168 hours');
BEGIN
 PERFORM _quota_init();
 -- A DB-wide sweep includes retired targets' retained proofs and honors each
 -- row's target floor. Do it once, rather than once per live target.
 IF (SELECT overflow FROM _limits(''))='evict_oldest_applied' AND
    (_quota_usage('')->>'reserved_terminal_rows')::bigint*10 >=
    (SELECT least(terminal_rows,terminal_bytes/256) FROM _limits(''))*9 THEN
  n:=n+_trim_applied(NULL,1000);
  IF clock_timestamp()-started>budget THEN RETURN n;END IF;
 END IF;
 FOR a IN SELECT name FROM target WHERE NOT retired AND (SELECT overflow FROM _limits(name))='evict_oldest_applied' ORDER BY name LOOP
  IF (_quota_usage(a.name)->>'reserved_terminal_rows')::bigint*10 >= (SELECT least(terminal_rows,terminal_bytes/256) FROM _limits(a.name))*9 THEN n:=n+_trim_applied(a.name,1000);END IF;
  IF clock_timestamp()-started>budget THEN RETURN n;END IF;
 END LOOP;
 LOOP
  k:=0;
  FOR a IN WITH applied_due AS MATERIALIZED (
   SELECT target,seq,terminal_at FROM receipt_terminal WHERE state='applied' AND terminal_at<=statement_timestamp()-aw
   ORDER BY terminal_at LIMIT (batch+1)/2 FOR UPDATE SKIP LOCKED
  ),retired_due AS MATERIALIZED (
   SELECT target,seq,terminal_at FROM receipt_terminal WHERE state='retired' AND terminal_at<=statement_timestamp()-rw
   ORDER BY terminal_at LIMIT batch/2 FOR UPDATE SKIP LOCKED
  ),due AS (SELECT * FROM applied_due UNION ALL SELECT * FROM retired_due),
  removed AS(DELETE FROM receipt_terminal r USING due WHERE (r.target,r.seq,r.terminal_at)=(due.target,due.seq,due.terminal_at) RETURNING r.target,r.state) SELECT target,count(*) n FROM removed GROUP BY target ORDER BY target LOOP
   PERFORM _quota_release(a.target,0,0,a.n);PERFORM _quota_release('',0,0,a.n);n:=n+a.n;k:=k+a.n;PERFORM _quota_clean(a.target,a.n);PERFORM _quota_clean('',a.n);
  END LOOP;
  IF k>0 THEN PERFORM _track('@row_expiry',-k::bigint);END IF;
  EXIT WHEN k<batch/2 OR clock_timestamp()-started>budget;batch:=least(10000,batch*2);
 END LOOP;RETURN n;
END
$$;

-- Invoked by the native sender in a separate transaction. All queue APIs are
-- independent of this DDL lock; busy parents are skipped, not waited on. This
-- keeps maintenance callable through SPI on PG15-19 without transaction control.
CREATE FUNCTION redis_async._maintain_partitions() RETURNS bigint LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,redis_async,pg_temp AS $$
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
   IF a.n>0 THEN PERFORM _receipt_notice(a.target,'{}'::bigint[]);END IF;
   PERFORM _quota_state(a.target,0,0,-a.applied,-a.retired,0);PERFORM _quota_state('',0,0,-a.applied,-a.retired,0);
   PERFORM _quota_release(a.target,0,0,a.n);PERFORM _quota_release('',0,0,a.n);PERFORM _quota_clean(a.target,a.n);PERFORM _quota_clean('',a.n);n:=n+a.n;
  END LOOP;
  EXECUTE format('ALTER EXTENSION pg_redis_async DROP TABLE redis_async.%I',p.relname);
  EXECUTE format('DROP TABLE redis_async.%I',p.relname);
  DELETE FROM terminal_partition_inserts WHERE day=d;
  DELETE FROM terminal_partition_deletes WHERE day=d;
  EXIT WHEN clock_timestamp()-started>interval '50 milliseconds';
 END LOOP;
 IF n>0 THEN PERFORM _track('@partition_expiry',-n);END IF;RETURN n;
END
$$;
CREATE FUNCTION redis_async._has_work() RETURNS boolean LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog,redis_async,pg_temp AS $$
 SELECT d.desired<>'stopped' AND (EXISTS(SELECT FROM runtime WHERE sealed<>generation) OR (d.desired='active' AND (EXISTS(SELECT FROM outbox_active a JOIN runtime r ON r.target=a.target WHERE r.enabled AND a.state IN('pending','retry') AND a.next_attempt_at<=statement_timestamp() AND (r.retry_at IS NULL OR r.retry_at<=statement_timestamp())) OR EXISTS(SELECT FROM dirty_set a JOIN runtime r ON r.target=a.target WHERE r.enabled AND a.state IN('pending','retry') AND a.next_attempt_at<=statement_timestamp() AND (r.retry_at IS NULL OR r.retry_at<=statement_timestamp()))))) FROM database_control d
$$;

CREATE FUNCTION redis_async.replay_dead_letter (target text, max_rows int DEFAULT 100)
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

CREATE FUNCTION redis_async._paused (t text)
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

CREATE FUNCTION redis_async.retire_receipts (receipts redis_async.receipt[], reason text)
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

CREATE FUNCTION redis_async.retire_target (target text, reason text)
  RETURNS void
  LANGUAGE plpgsql
  SECURITY DEFINER
  SET search_path = pg_catalog, redis_async, pg_temp
  AS $$
#variable_conflict use_column
BEGIN
  IF current_setting('transaction_isolation') NOT IN ('read committed','read uncommitted') THEN
    RAISE EXCEPTION 'target retirement requires READ COMMITTED' USING ERRCODE='25001';
  END IF;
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

CREATE FUNCTION redis_async._waiting (control redis_async.control_token, ms int, stopping boolean)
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

CREATE FUNCTION redis_async.wait_quiescent (control redis_async.control_token, timeout_ms int DEFAULT 2000)
  RETURNS redis_async.control_result
  LANGUAGE sql
  SECURITY DEFINER
  SET search_path = pg_catalog, redis_async, pg_temp
  AS $$
  SELECT
    _waiting ($1, $2, FALSE)
$$;

CREATE FUNCTION redis_async.wait_worker_stopped (control redis_async.control_token, timeout_ms int DEFAULT 2000)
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
CREATE FUNCTION redis_async.stats(target text DEFAULT NULL) RETURNS TABLE(target_name text,fence_key text,pending bigint,retry bigint,dead bigint,applied bigint,retired bigint,active_bytes bigint,reserved_terminal_bytes bigint,oldest_pending timestamptz,oldest_retained_terminal_at timestamptz,last_ack timestamptz,next_retry timestamptz,failures integer,event_errors bigint,error_code text,generation bigint,sealed bigint,epoch bigint,in_flight boolean,database_state text,worker_pid integer,last_dispatch timestamptz,limits jsonb) LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog,redis_async,pg_temp AS $$
 SELECT r.target,'__pg_redis_async:'||d.instance||':'||_database_oid()||':'||r.target,b.active-b.retry-b.dead,b.retry,b.dead,b.applied,b.retired,b.bytes,b.reserved*256,
 (SELECT min(created_at) FROM(SELECT created_at FROM outbox_active WHERE outbox_active.target=r.target AND state IN('pending','retry') UNION ALL SELECT created_at FROM dirty_set WHERE dirty_set.target=r.target AND state IN('pending','retry'))x),
 (SELECT min(terminal_at) FROM receipt_terminal WHERE receipt_terminal.target=r.target),r.last_ack,r.retry_at,r.net_failures,r.event_errors,r.error_code,r.generation,r.sealed,r.epoch,_in_flight(r.slot),d.desired,
 (SELECT pid FROM pg_locks WHERE locktype='advisory' AND database=_database_oid() AND classid=1970651250::oid AND objid=0 AND objsubid=2 AND granted LIMIT 1),r.last_dispatch,
 jsonb_build_object('active_rows',b.max_rows,'active_bytes',b.max_bytes,'terminal_rows',b.max_terminal,'terminal_bytes',b.max_terminal_bytes,'pool',jsonb_build_object('min_pool_size',t.min_pool_size,'max_pool_size',t.max_pool_size,'max_inflight_batches',t.max_inflight_batches),'options',to_jsonb(t)-'host'-'port'-'cred'-'ca'-'server_name','resync_required',r.resync_required OR EXISTS(SELECT FROM resync_state WHERE target=r.target),'total_applied',r.total_applied,'total_coalesced',r.total_coalesced,'total_batches',r.total_batches,'total_reconnects',r.total_reconnects,'total_clean_deleted',(_quota_usage(r.target)->>'total_clean_deleted')::bigint,'config_errors',r.config_errors,'metrics',r.metrics,'quota',_quota_usage(r.target))
 FROM runtime r JOIN target t ON t.name=r.target CROSS JOIN database_control d JOIN budget b ON b.scope=r.target WHERE ($1 IS NULL AND r.slot IS NOT NULL) OR r.target=$1 ORDER BY r.target
$$;
CREATE FUNCTION redis_async.database_stats() RETURNS jsonb LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog,redis_async,pg_temp AS $$
 SELECT jsonb_build_object('state',d.desired,'generation',d.generation,'sealed',d.sealed,'schema_abi',d.schema_abi,'retention',jsonb_build_object('applied',coalesce((SELECT applied FROM retention_policy),interval '24 hours')::text,'retired',coalesce((SELECT retired FROM retention_policy),interval '168 hours')::text),'pending',b.active-b.retry-b.dead,'retry',b.retry,'dead',b.dead,'applied',b.applied,'retired',b.retired,'active_bytes',b.bytes,'reserved_terminal_bytes',b.reserved*256,'worker_clock',_worker_clock(),'quota',_quota_usage(''),'totals',(SELECT jsonb_build_object('total_applied',sum(total_applied),'total_coalesced',sum(total_coalesced),'total_batches',sum(total_batches),'total_reconnects',sum(total_reconnects),'total_clean_deleted',(_quota_usage('')->>'total_clean_deleted')::bigint,'config_errors',sum(config_errors)) FROM runtime)) FROM database_control d CROSS JOIN budget b WHERE b.scope=''
$$;
CREATE FUNCTION redis_async._metrics(j jsonb) RETURNS void LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog,redis_async,pg_temp AS $$ UPDATE runtime SET metrics=metrics||(j->'metrics') WHERE target=j->>'t' AND generation=(j->>'g')::bigint $$;
CREATE FUNCTION redis_async.retire_dirty(target text,reason text) RETURNS integer LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,redis_async,pg_temp AS $$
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

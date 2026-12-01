-- Database-local Redis configuration. Only the two public administration functions
-- write private material. The native sender reads it outside the SQL projector.
CREATE FUNCTION redis_async._valid_destination_security(text,text) RETURNS boolean
  LANGUAGE C IMMUTABLE STRICT AS 'MODULE_PATHNAME','valid_destination_security_wrapper';
CREATE FUNCTION redis_async._valid_destination_server(text) RETURNS boolean
  LANGUAGE C IMMUTABLE STRICT AS 'MODULE_PATHNAME','valid_destination_server_wrapper';

CREATE FUNCTION redis_async._destination_options(t redis_async.target) RETURNS jsonb
  LANGUAGE sql IMMUTABLE STRICT SET search_path=pg_catalog AS $$
  SELECT jsonb_build_object('max_inflight_batches',t.max_inflight_batches,
    'eviction_check',t.eviction_check,'fence_mode',t.fence_mode,
    'connect_timeout_ms',t.connect_timeout_ms,'command_timeout_ms',t.command_timeout_ms,
    'projection_timeout_ms',t.projection_timeout_ms,'max_event_attempts',t.max_event_attempts,
    'batch_rows',t.batch_rows,'batch_keys',t.batch_keys,'noop_verify_fence',t.noop_verify_fence)
$$;

CREATE FUNCTION redis_async.add_destination(name text, config jsonb) RETURNS void
  LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,redis_async,pg_temp AS $$
DECLARE
  old target; dest target; opts jsonb; sec jsonb; k text; v jsonb;
BEGIN
  IF current_setting('transaction_isolation') NOT IN ('read committed','read uncommitted') THEN
    RAISE EXCEPTION 'destination configuration requires READ COMMITTED' USING ERRCODE='25001';
  END IF;
  PERFORM FROM database_control FOR UPDATE;
  IF $1 IS NULL OR $1 !~ '^[a-z][a-z0-9_]{0,47}$' OR jsonb_typeof($2) IS DISTINCT FROM 'object'
    OR NOT ($2 ?& ARRAY['host','security']) OR ($2 - ARRAY['host','port','db','tls_mode','tls_server_name',
        'min_pool_size','max_pool_size','options','security']) <> '{}'::jsonb THEN
    RAISE EXCEPTION 'invalid destination configuration' USING ERRCODE='23514';
  END IF;
  opts := coalesce($2->'options','{}'::jsonb);
  sec := $2->'security';
  IF jsonb_typeof(opts) <> 'object' OR jsonb_typeof(sec) <> 'object' THEN
    RAISE EXCEPTION 'invalid destination configuration' USING ERRCODE='23514';
  END IF;
  FOR k,v IN SELECT * FROM jsonb_each($2 - ARRAY['options','security']) UNION ALL SELECT * FROM jsonb_each(opts) LOOP
    IF (CASE WHEN k IN ('host','tls_mode','tls_server_name','eviction_check','fence_mode') THEN jsonb_typeof(v)<>'string'
            WHEN k='noop_verify_fence' THEN jsonb_typeof(v)<>'boolean'
            ELSE jsonb_typeof(v)<>'number' OR v::text !~ '^[0-9]{1,10}$' END) THEN
      RAISE EXCEPTION 'invalid destination field type' USING ERRCODE='23514';
    END IF;
  END LOOP;
  IF (opts - ARRAY['max_inflight_batches','eviction_check','fence_mode','connect_timeout_ms','command_timeout_ms',
     'projection_timeout_ms','max_event_attempts','batch_rows','batch_keys','noop_verify_fence']) <> '{}'::jsonb THEN
    RAISE EXCEPTION 'unknown destination option' USING ERRCODE='23514';
  END IF;
  opts := '{"max_inflight_batches":1,"eviction_check":"strict","fence_mode":"strict_persistent","connect_timeout_ms":2000,"command_timeout_ms":2000,"projection_timeout_ms":100,"max_event_attempts":10,"batch_rows":128,"batch_keys":32,"noop_verify_fence":false}'::jsonb || opts;
  BEGIN
    dest := jsonb_populate_record(NULL::target,
      '{"port":6379,"db":0,"min_pool_size":1,"max_pool_size":1}'::jsonb ||
      ($2 - ARRAY['security','options','tls_mode','tls_server_name']) || opts);
  EXCEPTION WHEN numeric_value_out_of_range THEN
    RAISE EXCEPTION 'destination number out of range' USING ERRCODE='23514';
  END;
  dest.host := lower(dest.host COLLATE "C");
  dest.tls := coalesce($2->>'tls_mode','verify_full');
  dest.server_name := lower(coalesce($2->>'tls_server_name',dest.host) COLLATE "C");
  IF dest.tls NOT IN ('disabled','verify_full') OR length(dest.host) NOT BETWEEN 1 AND 253 OR dest.host ~ '[[:space:]/@]'
    OR (dest.tls='disabled' AND $2 ? 'tls_server_name') OR (dest.tls='verify_full' AND NOT _valid_destination_server(dest.server_name))
    OR NOT _valid_destination_security(dest.tls,sec::text) THEN
    RAISE EXCEPTION 'invalid destination configuration' USING ERRCODE='23514';
  END IF;
  SELECT * INTO old FROM target t WHERE t.name=$1;
  IF FOUND THEN
    IF old.retired OR ROW(old.host,old.port,old.db,old.tls,old.server_name,old.min_pool_size,old.max_pool_size)
        IS DISTINCT FROM ROW(dest.host,dest.port,dest.db,dest.tls,dest.server_name,dest.min_pool_size,dest.max_pool_size)
      OR _destination_options(old)<>opts OR NOT EXISTS(SELECT FROM destination_security s WHERE s.target=$1 AND s.material=sec::text) THEN
      RAISE EXCEPTION 'target name already bound; use rotation or a new target';
    END IF;
    RETURN;
  END IF;
  PERFORM _track('@control',0);
  PERFORM _quota_init();
  -- PostgreSQL constraint DETAIL can contain a rendering of the input row.
  BEGIN
    INSERT INTO target(name,host,port,db,tls,server_name,auth_mode,requires_tls_material,min_pool_size,max_pool_size,
      max_inflight_batches,eviction_check,fence_mode,connect_timeout_ms,command_timeout_ms,projection_timeout_ms,
      max_event_attempts,batch_rows,batch_keys,noop_verify_fence)
    VALUES($1,dest.host,dest.port,dest.db,dest.tls,dest.server_name,sec->>'auth',sec ?| ARRAY['ca_certificate','client_certificate'],
      dest.min_pool_size,dest.max_pool_size,dest.max_inflight_batches,dest.eviction_check,dest.fence_mode,dest.connect_timeout_ms,
      dest.command_timeout_ms,dest.projection_timeout_ms,dest.max_event_attempts,dest.batch_rows,dest.batch_keys,dest.noop_verify_fence);
  EXCEPTION WHEN check_violation OR not_null_violation THEN
    RAISE EXCEPTION 'invalid destination configuration' USING ERRCODE='23514';
  WHEN unique_violation THEN
    RAISE EXCEPTION 'destination endpoint already registered' USING ERRCODE='23505';
  END;
  -- The target INSERT trigger also runs during pg_restore and provisions bare none.
  INSERT INTO destination_security(target,material) VALUES($1,sec::text) ON CONFLICT (target) DO NOTHING;
  PERFORM _quota_scope_created($1);
  PERFORM _quota_init($1);
END
$$;

CREATE FUNCTION redis_async.set_destination_security(name text, security jsonb) RETURNS redis_async.control_token
  LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,redis_async,pg_temp AS $$
DECLARE d database_control; mode text;
BEGIN
  IF current_setting('transaction_isolation') NOT IN ('read committed','read uncommitted') THEN
    RAISE EXCEPTION 'destination configuration requires READ COMMITTED' USING ERRCODE='25001';
  END IF;
  SELECT * INTO d FROM database_control FOR UPDATE;
  SELECT t.tls INTO mode FROM target t WHERE t.name=$1 AND NOT t.retired;
  IF NOT FOUND THEN RAISE EXCEPTION 'unknown or retired target'; END IF;
  IF NOT coalesce(_valid_destination_security(mode,$2::text),false) THEN
    RAISE EXCEPTION 'invalid destination security' USING ERRCODE='23514';
  END IF;
  INSERT INTO destination_security AS s(target,material) VALUES($1,$2::text)
    ON CONFLICT(target) DO UPDATE SET material=excluded.material WHERE s.material<>excluded.material;
  IF NOT FOUND THEN
    RETURN ROW(d.instance,_database_oid(),$1,(SELECT generation FROM runtime r WHERE r.target=$1),'rotate')::control_token;
  END IF;
  UPDATE target t SET auth_mode=$2->>'auth',requires_tls_material=$2 ?| ARRAY['ca_certificate','client_certificate'] WHERE t.name=$1;
  RETURN _control($1,'rotate');
END
$$;

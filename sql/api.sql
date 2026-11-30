SET LOCAL search_path = pg_catalog, redis_async, pg_temp;

CREATE FUNCTION redis_async.configure_target (name text, redis_host text, redis_port int DEFAULT 6379, redis_db int DEFAULT 0, tls_mode text DEFAULT 'verify_full', tls_server_name text DEFAULT NULL, ca_ref text DEFAULT NULL, credentials_ref text DEFAULT NULL)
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

CREATE FUNCTION redis_async._control(t text,a text) RETURNS redis_async.control_token LANGUAGE plpgsql SET search_path=pg_catalog,redis_async,pg_temp AS $$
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

CREATE FUNCTION redis_async.set_enabled (target text, enabled boolean)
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

CREATE FUNCTION redis_async.set_database_delivery (enabled boolean)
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

CREATE FUNCTION redis_async.request_worker_start ()
  RETURNS redis_async.control_token
  LANGUAGE sql
  SECURITY DEFINER
  SET search_path = pg_catalog, redis_async, pg_temp
  AS $$
  SELECT
    _control (NULL, 'start')
$$;

CREATE FUNCTION redis_async.request_worker_stop ()
  RETURNS redis_async.control_token
  LANGUAGE sql
  SECURITY DEFINER
  SET search_path = pg_catalog, redis_async, pg_temp
  AS $$
  SELECT
    _control (NULL, 'stop')
$$;

CREATE FUNCTION redis_async.rotate_target_security (target text, credentials_ref text, ca_ref text)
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

CREATE FUNCTION redis_async.reload_credentials ()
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
CREATE FUNCTION redis_async.set_target_pool (target text, min_pool_size integer, max_pool_size integer)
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

CREATE FUNCTION redis_async.set_retention (applied interval, retired interval)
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

CREATE FUNCTION redis_async._prefixes (p text[])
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

CREATE FUNCTION redis_async.register_script (name text, version text, source text, key_prefixes text[])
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

CREATE FUNCTION redis_async.register_projector (name text, version text, function_signature regprocedure, required_capabilities text[] DEFAULT '{}', allowed_scripts text[] DEFAULT '{}')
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

CREATE FUNCTION redis_async.configure_projector_policy (name text, allowed_roles regrole[], allowed_targets text[], key_prefixes text[])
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

CREATE FUNCTION redis_async.activate_projector (name text, version text)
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

CREATE FUNCTION redis_async.configure_limits(limits jsonb,target text DEFAULT NULL) RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,redis_async,pg_temp AS $$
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



CREATE FUNCTION redis_async.enqueue_batch(target text,projector text,logical_keys text[]) RETURNS redis_async.receipt[] LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,redis_async,pg_temp AS $$
#variable_conflict use_column
DECLARE p redis_async.projector; who oid:=_actor(); result receipt[]; r receipt; c bigint;
BEGIN
 IF coalesce(cardinality($3),0) NOT BETWEEN 1 AND 1024 OR array_ndims($3)<>1 OR EXISTS(SELECT FROM unnest($3) k WHERE k IS NULL OR octet_length(k) NOT BETWEEN 1 AND 1024) THEN RAISE EXCEPTION 'expected 1..1024 valid keys';END IF;
 LOCK TABLE outbox_active,dirty_set IN ROW EXCLUSIVE MODE;
 SELECT * INTO p FROM _admission($1,$2,who);
 PERFORM _quota_init($1);
 SELECT sum(512+octet_length(k)) INTO c FROM unnest($3) k;
 IF NOT _admit($1,cardinality($3),c,cardinality($3)) THEN RETURN '{}'::receipt[];END IF;
 WITH added AS(INSERT INTO outbox_active(target,projector,version,revision,policy,logical_key,owner_role,cost)
 SELECT $1,$2,p.version,p.revision,p.policy,k,who,512+octet_length(k) FROM unnest($3) WITH ORDINALITY x(k,n) ORDER BY n RETURNING target,seq)
 SELECT array_agg(ROW(target,seq)::receipt ORDER BY seq) INTO result FROM added;
 FOREACH r IN ARRAY result LOOP PERFORM _track(r.target,r.seq);END LOOP;RETURN result;
END
$$;

CREATE FUNCTION redis_async.enqueue (target text, projector text, logical_key text)
  RETURNS redis_async.receipt
  LANGUAGE sql
  SECURITY DEFINER
  SET search_path = pg_catalog, redis_async, pg_temp
  AS $$
  SELECT
    (enqueue_batch ($1, $2, ARRAY[$3]))[1]
$$;

CREATE FUNCTION redis_async.transaction_receipts (targets text[])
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

CREATE FUNCTION redis_async._check_receipts (r redis_async.receipt[])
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

CREATE FUNCTION redis_async._receipt_status (receipts redis_async.receipt[])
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
  PERFORM _receipt_lookup();
  -- A wait can span ATTACH PARTITION. Replan this fixed lookup each time:
  -- a cached empty/older partition tree can otherwise omit a new proof even
  -- after the same snapshot sees its outbox deletion. Values stay bound.
  FOR item IN EXECUTE $receipt_lookup$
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
  x.seq $receipt_lookup$ USING $1 LOOP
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

CREATE FUNCTION redis_async.receipt_status(receipts redis_async.receipt[]) RETURNS SETOF redis_async.receipt_state
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,redis_async,pg_temp AS $$
BEGIN
 PERFORM _check_receipts($1);
 RETURN QUERY SELECT * FROM _receipt_status($1);
END
$$;

CREATE FUNCTION redis_async._wait_begin(ms integer) RETURNS bigint LANGUAGE plpgsql SET search_path=pg_catalog,redis_async,pg_temp AS $$
#variable_conflict use_column
DECLARE b int;first_slot integer:=_ledger_slot()%64;
BEGIN
 IF ms IS NULL OR ms NOT BETWEEN 0 AND 30000 OR current_setting('transaction_isolation') NOT IN ('read committed','read uncommitted') THEN RAISE EXCEPTION 'wait requires READ COMMITTED and timeout 0..30000 ms';END IF;
 FOR b IN 0..63 LOOP IF pg_try_advisory_xact_lock(1970651251,(first_slot+b)%64) THEN RETURN _monotonic_ms();END IF;END LOOP;
 RAISE EXCEPTION 'wait slots exhausted';
END
$$;

CREATE FUNCTION redis_async.wait_synced (receipts redis_async.receipt[], timeout_ms int DEFAULT 200)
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
  PERFORM _check_receipts($1);
  IF $2>0 THEN
    PERFORM _subscribe_receipts(array_agg(x.target ORDER BY ord),array_agg(x.seq ORDER BY ord))
    FROM unnest($1) WITH ORDINALITY x(target,seq,ord);
  END IF;
  LOOP
    observed:=_receipt_generation();
    SELECT
      array_agg(s ORDER BY s.target, s.seq),
      bool_or(s.status IN ('dead', 'unknown', 'retired')),
      bool_and(s.status = 'applied')
    INTO
      items,
      bad,
      ok
    FROM
      _receipt_status ($1) s;
    elapsed := (_monotonic_ms() - started)::integer;
    IF bad OR ok OR elapsed >= $2 THEN
      IF $2>0 THEN PERFORM _unsubscribe_receipts();END IF;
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
      _wait_receipts(observed,least(1000,$2-elapsed));
  END LOOP;
END
$$;

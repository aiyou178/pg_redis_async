SET LOCAL search_path = pg_catalog, redis_async, pg_temp;

CREATE FUNCTION redis_async.configure_target (name text, redis_host text, redis_port int DEFAULT 6379, redis_db int DEFAULT 0, tls_mode text DEFAULT 'verify_full', tls_server_name text DEFAULT NULL, ca_ref text DEFAULT NULL, credentials_ref text DEFAULT NULL)
  RETURNS void
  LANGUAGE plpgsql
  SECURITY DEFINER
  SET search_path = pg_catalog, redis_async, pg_temp
  AS $$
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
    coalesce($6, $2),
    $7,
    $8) THEN
      RAISE EXCEPTION 'target name already bound; use rotation or a new target';
    END IF;
    RETURN;
  END IF;
  INSERT INTO target (name, host, port, db, tls, server_name, ca, cred)
    VALUES ($1, lower($2), $3, $4, $5, coalesce($6, $2), $7, $8);
END
$$;

CREATE FUNCTION redis_async._control (t text, a text)
  RETURNS redis_async.control_token
  LANGUAGE plpgsql
  SET search_path = pg_catalog, redis_async, pg_temp
  AS $$
DECLARE
  d database_control;
  g bigint;
BEGIN
  PERFORM
    _track (
      CASE WHEN a = 'start' THEN
        '@start'
      ELSE
        '@control'
      END, 0);
  SELECT
    *
  INTO
    d
  FROM
    database_control
  FOR UPDATE;
  IF t IS NULL THEN
    IF a = 'enable' AND d.desired = 'stopped' THEN
      RAISE EXCEPTION 'use request_worker_start';
    END IF;
    UPDATE
      database_control
    SET
      desired = CASE a
      WHEN 'stop' THEN
        'stopped'
      WHEN 'pause' THEN
        'paused'
      ELSE
        'active'
      END,
      generation = generation + 1
    RETURNING
      generation
    INTO
      g;
    UPDATE
      runtime r
    SET
      generation = generation + 1,
      retry_at = NULL
    WHERE
      slot IS NOT NULL;
  ELSE
    UPDATE
      runtime r
    SET
      enabled = CASE a
      WHEN 'enable' THEN
        TRUE
      WHEN 'pause' THEN
        FALSE
      ELSE
        enabled
      END,
      generation = generation + 1,
      retry_at = NULL
    WHERE
      r.target = t
      AND slot IS NOT NULL
    RETURNING
      generation
    INTO
      g;
    IF NOT FOUND THEN
      RAISE EXCEPTION 'unknown or retired target';
    END IF;
  END IF;
  RETURN (d.instance, _database_oid(),
    t,
    g,
    a);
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
  UPDATE redis_async.target a SET min_pool_size=$2, max_pool_size=$3 WHERE a.name=$1;
  RETURN _control ($1, 'pool');
END
$$;

CREATE FUNCTION redis_async.set_retention (applied interval, retired interval)
  RETURNS void
  LANGUAGE plpgsql
  SECURITY DEFINER
  SET search_path = pg_catalog, redis_async, pg_temp
  AS $$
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
  IF $1 IS NULL OR $1 !~ '^[a-z][a-z0-9_]{0,47}$' OR $2 IS NULL OR $2 !~ '^[[:alnum:]_.-]{1,48}$' OR NOT pg_has_role(SESSION_USER, f.proowner, 'USAGE') OR f.prokind != 'f' OR f.provolatile != 's' OR f.prosecdef OR f.proretset OR f.proargtypes != '25 3802'::oidvector OR f.prorettype != 'jsonb'::regtype OR f.nspname LIKE 'pg_temp%' OR f.nspname IN ('pg_catalog', 'redis_async') THEN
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
  INSERT INTO projector_version
    VALUES ($1, $2, format('%I.%I(text,jsonb)', f.nspname, f.proname), encode(sha256 (convert_to(pg_get_functiondef($3), 'UTF8')), 'hex'), $4, $5);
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
    VALUES ($1, $2, $3, $4)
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

CREATE FUNCTION redis_async.configure_limits (limits jsonb, target text DEFAULT NULL)
  RETURNS void
  LANGUAGE plpgsql
  SECURITY DEFINER
  SET search_path = pg_catalog, redis_async, pg_temp
  AS $$
DECLARE
  k text;
  n bigint;
  col text;
BEGIN
  IF jsonb_typeof($1) IS DISTINCT FROM 'object' OR $1 = '{}' OR ($2 IS NOT NULL AND NOT EXISTS (
    SELECT
    FROM
      target t
    WHERE
      t.name = $2 AND NOT retired)) THEN
    RAISE EXCEPTION 'invalid budget scope or limits';
  END IF;
  PERFORM
    _track ('@control', 0);
  FOR k IN
  SELECT
    jsonb_object_keys($1)
    LOOP
      col := CASE k
      WHEN 'active_rows' THEN
        'max_rows'
      WHEN 'active_bytes' THEN
        'max_bytes'
      WHEN 'terminal_rows' THEN
        'max_terminal'
      WHEN 'terminal_bytes' THEN
        'max_terminal_bytes'
      END;
      IF col IS NULL OR jsonb_typeof($1 -> k) != 'number' OR ($1 ->> k) !~ '^[1-9][0-9]{0,14}$' THEN
        RAISE EXCEPTION 'unknown or invalid hard limit';
      END IF;
      n := ($1 ->> k)::bigint;
      EXECUTE format('UPDATE redis_async.budget SET %I=$1/16+CASE WHEN bucket<$1%%16 THEN 1 ELSE 0 END WHERE scope=$2', col)
      USING n, coalesce($2, '');
    END LOOP;
END
$$;

CREATE FUNCTION redis_async._reserve (s text, c integer)
  RETURNS integer
  LANGUAGE plpgsql
  SET search_path = pg_catalog, redis_async, pg_temp
  AS $$
DECLARE
  b integer;
BEGIN
  SELECT
    q.bucket
  INTO
    b
  FROM
    budget q
  WHERE
    q.scope = s
    AND active < max_rows
    AND bytes + c <= max_bytes
    AND reserved < max_terminal
    AND (reserved + 1) * 256 <= max_terminal_bytes
  ORDER BY
    ((q.bucket - (pg_backend_pid() % 16) + 16) % 16)
  LIMIT 1
  FOR UPDATE
    SKIP LOCKED;
  IF b IS NULL THEN
    RAISE EXCEPTION 'queue budget exhausted or reserved by concurrent writers'
      USING ERRCODE = '53000';
  END IF;
  UPDATE
    budget
  SET
    active = active + 1,
    bytes = bytes + c,
    reserved = reserved + 1
  WHERE
    scope = s
    AND bucket = b;
  RETURN b;
END
$$;

CREATE FUNCTION redis_async.enqueue_batch (target text, projector text, logical_keys text[])
  RETURNS redis_async.receipt[]
  LANGUAGE plpgsql
  SECURITY DEFINER
  SET search_path = pg_catalog, redis_async, pg_temp
  AS $$
DECLARE
  p redis_async.projector;
  k text;
  n bigint;
  c integer;
  d integer;
  b integer;
  result receipt[] := '{}';
  who oid := SESSION_USER::regrole;
BEGIN
  IF coalesce(cardinality($3), 0)
    NOT BETWEEN 1 AND 1024 OR array_ndims($3) != 1 THEN
    RAISE EXCEPTION 'expected 1..1024 keys';
  END IF;
  PERFORM
  FROM
    target t
  WHERE
    t.name = $1
    AND NOT retired
  FOR KEY SHARE;
  IF NOT FOUND THEN
    RAISE EXCEPTION 'unknown or retired target';
  END IF;
  SELECT
    v.*
  INTO
    p
  FROM
    projector v
    JOIN POLICY z ON z.id = v.policy
  WHERE
    v.name = $2
    AND v.version IS NOT NULL
    AND $1 = ANY (z.targets)
    AND EXISTS (
      SELECT
      FROM
        pg_roles r
      WHERE
        r.oid = ANY (z.roles::oid[])
        AND pg_has_role(who, r.oid, 'USAGE'))
          FOR SHARE OF v;
  IF NOT FOUND THEN
    RAISE EXCEPTION 'projector or target not authorized'
      USING ERRCODE = '42501';
  END IF;
  FOREACH k IN ARRAY $3 LOOP
    IF k IS NULL OR octet_length(k)
      NOT BETWEEN 1 AND 1024 THEN
      RAISE EXCEPTION 'invalid logical key size';
    END IF;
    c := 512 + octet_length(k);
    d := _reserve ('', c);
    b := _reserve ($1, c);
    INSERT INTO outbox_active (target, projector, version, revision, policy, logical_key, owner_role, cost, db_bucket, target_bucket)
        VALUES ($1, $2, p.version, p.revision, p.policy, k, who, c, d, b)
      RETURNING
        seq
      INTO
        n;
    PERFORM
      _track ($1, n);
    result := array_append(result, ROW ($1, n)::receipt);
  END LOOP;
  RETURN result;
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

CREATE FUNCTION redis_async.receipt_status (receipts redis_async.receipt[])
  RETURNS SETOF redis_async.receipt_state
  LANGUAGE plpgsql
  SECURITY DEFINER
  SET search_path = pg_catalog, redis_async, pg_temp
  AS $$
DECLARE
  item record;
  who oid := SESSION_USER::regrole;
  can_read boolean := coalesce(pg_has_role(who, to_regrole('redis_async_reader'), 'USAGE'), FALSE)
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
      RAISE EXCEPTION 'receipt belongs to another role' USING ERRCODE = '42501';
END IF;
  RETURN NEXT ROW (item.target,
    item.seq,
    item.status,
    item.reason,
    item.next_attempt_at)::receipt_state;
END LOOP;
END
$$;

CREATE FUNCTION redis_async._wait_begin (ms int)
  RETURNS bigint
  LANGUAGE plpgsql
  SET search_path = pg_catalog, redis_async, pg_temp
  AS $$
BEGIN
  IF ms IS NULL OR ms NOT BETWEEN 0 AND 30000 OR current_setting('transaction_isolation')
    NOT IN ('read committed', 'read uncommitted') THEN
    RAISE EXCEPTION 'wait requires READ COMMITTED and timeout 0..30000 ms';
  END IF;
  IF NOT EXISTS (
    SELECT
    FROM
      generate_series(0, 63) b
    WHERE
      pg_try_advisory_xact_lock(1970651251, b)
    LIMIT 1) THEN
RAISE EXCEPTION 'wait slots exhausted';
END IF;
  RETURN _monotonic_ms();
END
$$;

CREATE FUNCTION redis_async.wait_synced (receipts redis_async.receipt[], timeout_ms int DEFAULT 200)
  RETURNS redis_async.wait_result
  LANGUAGE plpgsql
  SECURITY DEFINER
  SET search_path = pg_catalog, redis_async, pg_temp
  AS $$
DECLARE
  started bigint := _wait_begin ($2);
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
      pg_sleep(least (10, $2 - elapsed) / 1000.0);
  END LOOP;
END
$$;

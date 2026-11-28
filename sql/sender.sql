SET LOCAL search_path = pg_catalog, redis_async, pg_temp;

CREATE FUNCTION redis_async._settings ()
  RETURNS jsonb
  LANGUAGE sql
  STABLE
  SECURITY DEFINER
  SET search_path = pg_catalog, redis_async, pg_temp
  AS $$
  SELECT
    jsonb_build_object('desired', d.desired, 'generation', d.generation, 'sealed', d.sealed, 'reload', d.reload_generation, 'targets', coalesce((
        SELECT
          jsonb_agg(jsonb_build_object('name', t.name, 'host', t.host, 'port', t.port, 'db', t.db, 'tls', t.tls, 'server', t.server_name, 'cred', t.cred, 'ca', t.ca, 'min_pool_size', t.min_pool_size, 'max_pool_size', t.max_pool_size, 'slot', r.slot, 'gen', r.generation, 'epoch', r.epoch, 'may_write', r.writer_epoch > r.sealed_epoch, 'sealed', r.sealed, 'active', r.enabled
              AND d.desired = 'active', 'ready', r.retry_at IS NULL
              OR r.retry_at <= statement_timestamp(), 'fence', '__pg_redis_async:' || d.instance || ':' || _database_oid() || ':' || t.name)
      ORDER BY r.slot)
      FROM target t
      JOIN runtime r ON t.name = r.target
      WHERE
        NOT t.retired), '[]'))
  FROM
    database_control d
$$;

CREATE FUNCTION redis_async._epoch (j jsonb)
  RETURNS bigint
  LANGUAGE sql
  SECURITY DEFINER
  SET search_path = pg_catalog, redis_async, pg_temp
  SET synchronous_commit = ON
  AS $$
  UPDATE
    runtime
  SET
    epoch = epoch + 1,
    last_dispatch = clock_timestamp()
  WHERE
    target = $1 ->> 't'
    AND generation = ($1 ->> 'g')::bigint
    AND slot IS NOT NULL
  RETURNING
    epoch
$$;

CREATE FUNCTION redis_async._secret (j jsonb)
  RETURNS void
  LANGUAGE sql
  SECURITY DEFINER
  SET search_path = pg_catalog, redis_async, pg_temp
  AS $$
  UPDATE
    runtime
  SET
    secret_digest = j ->> 'digest',
    generation = generation + 1,
    retry_at = NULL
  WHERE
    target = j ->> 't'
    AND generation = (j ->> 'g')::bigint
    AND secret_digest IS DISTINCT FROM j ->> 'digest'
$$;

-- An unanswered handshake never acquires permission to submit application writes.
CREATE FUNCTION redis_async._grant_session (j jsonb)
  RETURNS boolean
  LANGUAGE sql
  SECURITY DEFINER
  SET search_path = pg_catalog, redis_async, pg_temp
  AS $$
  UPDATE
    runtime
  SET
    writer_epoch = epoch
  WHERE
    target = j ->> 't'
    AND enabled
    AND generation = (j ->> 'g')::bigint
    AND epoch = (j ->> 'epoch')::bigint
    AND (
      SELECT
        desired = 'active'
      FROM
        database_control)
  RETURNING
    TRUE
$$;

CREATE FUNCTION redis_async._seal (j jsonb)
  RETURNS void
  LANGUAGE sql
  SECURITY DEFINER
  SET search_path = pg_catalog, redis_async, pg_temp
  AS $$
  UPDATE
    runtime
  SET
    sealed = generation,
    sealed_epoch = epoch,
    net_failures = 0,
    error_code = NULL,
    retry_at = NULL
  WHERE
    target = j ->> 't'
    AND generation = (j ->> 'g')::bigint
    AND epoch = (j ->> 'epoch')::bigint
    AND (NOT enabled
      OR (
        SELECT
          desired != 'active'
        FROM
          database_control))
$$;

CREATE FUNCTION redis_async._db_seal (g bigint)
  RETURNS boolean
  LANGUAGE sql
  SECURITY DEFINER
  SET search_path = pg_catalog, redis_async, pg_temp
  AS $$
  UPDATE
    database_control
  SET
    sealed = g
  WHERE
    generation = g
    AND desired != 'active'
    AND NOT EXISTS (
      SELECT
      FROM
        runtime
      WHERE
        slot IS NOT NULL
        AND sealed != generation)
  RETURNING
    TRUE
$$;

CREATE FUNCTION redis_async._net (j jsonb)
  RETURNS void
  LANGUAGE plpgsql
  SECURITY DEFINER
  SET search_path = pg_catalog, redis_async, pg_temp
  AS $$
DECLARE
  a outbox_active;
  due timestamptz;
BEGIN
  UPDATE
    runtime
  SET
    net_failures = CASE WHEN j ->> 'err' IS NULL THEN
      0
    ELSE
      least (net_failures + 1, 30)
    END,
    total_failures = total_failures + (j ->> 'err' IS NOT NULL)::int,
    error_code = j ->> 'err',
    retry_at = CASE WHEN j ->> 'err' IS NOT NULL THEN
      clock_timestamp() + make_interval(secs => least (30, 0.1 * power(2, least (net_failures, 9))) * (0.8 + 0.4 * random()))
    END,
    last_dispatch = clock_timestamp()
  WHERE
    target = j ->> 't'
    AND generation = (j ->> 'g')::bigint
  RETURNING
    retry_at
  INTO
    due;
  IF NOT FOUND OR due IS NULL THEN
    RETURN;
  END IF;
  FOR a IN
  SELECT
    *
  FROM
    outbox_active q
  WHERE
    q.target = j ->> 't'
    AND q.seq IN (
      SELECT
        jsonb_array_elements_text(j -> 'ids')::bigint)
    AND q.state IN ('pending', 'retry')
  ORDER BY
    q.seq
  FOR UPDATE LOOP
    UPDATE
      outbox_active
    SET
      total_attempts = total_attempts + 1,
      state = 'retry',
      reason = j ->> 'err',
      next_attempt_at = due
    WHERE
      target = a.target
      AND seq = a.seq;
    IF a.state = 'pending' THEN
      UPDATE
        budget
      SET
        retry = retry + 1
      WHERE (scope = ''
        AND bucket = a.db_bucket)
        OR (scope = a.target
          AND bucket = a.target_bucket);
    END IF;
  END LOOP;
END
$$;

CREATE FUNCTION redis_async._take (j jsonb)
  RETURNS jsonb
  LANGUAGE sql
  STABLE
  SECURITY DEFINER
  SET search_path = pg_catalog, redis_async, pg_temp
  AS $$
  WITH head AS MATERIALIZED (
    SELECT
      a.*
    FROM
      outbox_active a
      JOIN runtime r ON r.target = a.target
      CROSS JOIN database_control d
    WHERE
      a.target = j ->> 't'
      AND r.enabled
      AND r.generation = (
        j ->> 'g'
)::bigint
      AND d.desired = 'active'
      AND a.state IN (
        'pending', 'retry'
)
      AND a.next_attempt_at <= statement_timestamp(
)
      AND NOT EXISTS (
        SELECT
        FROM
          outbox_active older
        WHERE (
          older.target,
          older.projector,
          older.logical_key
) = (
          a.target,
          a.projector,
          a.logical_key
)
        AND older.revision < a.revision
)
    ORDER BY
      a.next_attempt_at,
      a.seq
    LIMIT 128
),
first_item AS (
  SELECT
    *
  FROM
    head
  ORDER BY
    next_attempt_at,
    seq
  LIMIT 1
)
SELECT
  jsonb_build_object('ids', (
      SELECT
        jsonb_agg(h.seq ORDER BY h.seq)
      FROM head h
    WHERE (h.projector, h.revision, h.policy, h.logical_key) = (a.projector, a.revision, a.policy, a.logical_key)), 'key', a.logical_key, 'sig', v.signature, 'digest', v.digest, 'ctx', jsonb_build_object('target', a.target, 'version', a.version, 'projection_time', statement_timestamp()), 'prefixes', p.prefixes, 'caps', v.capabilities, 'scripts', coalesce((
  SELECT
    jsonb_object_agg(s.name || '@' || s.version, jsonb_build_object('compiled', s.compiled, 'prefixes', s.prefixes))
  FROM script s
WHERE (s.name || '@' || s.version) = ANY (v.scripts)), '{}'))
FROM
  first_item a
  JOIN projector_version v ON (v.name,
    v.version) = (a.projector,
    a.version)
  JOIN POLICY p ON p.id = a.policy
$$;

-- INVOKER: consumer SQL runs with the restricted sender's SELECT/EXECUTE and RLS.
CREATE FUNCTION redis_async._evaluate (j jsonb)
  RETURNS jsonb
  LANGUAGE plpgsql
  SET search_path = pg_catalog, redis_async, pg_temp
  AS $$
DECLARE
  f regprocedure;
  q text;
  v jsonb;
BEGIN
  f := to_regprocedure(j ->> 'sig');
  IF f IS NULL OR encode(sha256 (convert_to(pg_get_functiondef(f), 'UTF8')), 'hex') IS DISTINCT FROM j ->> 'digest' THEN
    RETURN NULL;
  END IF;
  SELECT
    format('SELECT %I.%I($1,$2)', n.nspname, p.proname)
  INTO
    q
  FROM
    pg_proc p
    JOIN pg_namespace n ON n.oid = p.pronamespace
  WHERE
    p.oid = f;
  EXECUTE q INTO v
  USING j ->> 'key', j -> 'ctx';
  IF v IS NULL OR octet_length(v::text) > 262144 THEN
    RETURN NULL;
  END IF;
  RETURN v;
EXCEPTION
  WHEN query_canceled
    OR OTHERS THEN
    RETURN NULL;
END
$$;

-- Move exactly the rows returned by DELETE. Bucket accounting and terminal writes commit together.
CREATE FUNCTION redis_async._finish (t text, ids bigint[], st text, why text)
  RETURNS int
  LANGUAGE plpgsql
  SET search_path = pg_catalog, redis_async, pg_temp
  AS $$
DECLARE
  a record;
  n int := 0;
BEGIN
  FOR a IN WITH moved AS (
    DELETE FROM outbox_active q
    WHERE q.target = t
      AND q.seq = ANY (ids)
      AND (st = 'retired'
        OR q.state IN ('pending', 'retry'))
    RETURNING
      *
),
ins AS (
INSERT INTO receipt_terminal (target, seq, owner_role, state, reason, db_bucket, target_bucket)
  SELECT
    target,
    seq,
    owner_role,
    st,
    why,
    db_bucket,
    target_bucket
  FROM
    moved
)
SELECT
  *
FROM
  moved
ORDER BY
  seq LOOP
    UPDATE
      budget
    SET
      active = active - 1,
      bytes = bytes - a.cost,
      retry = retry - (a.state = 'retry')::int,
      dead = dead - (a.state = 'dead')::int,
      applied = applied + (st = 'applied')::int,
      retired = retired + (st = 'retired')::int
    WHERE (scope = ''
      AND bucket = a.db_bucket)
      OR (scope = t
        AND bucket = a.target_bucket);
    n := n + 1;
  END LOOP;
  RETURN n;
END
$$;

CREATE FUNCTION redis_async._result (j jsonb)
  RETURNS void
  LANGUAGE plpgsql
  SECURITY DEFINER
  SET search_path = pg_catalog, redis_async, pg_temp
  AS $$
DECLARE
  t text := j ->> 't';
  ids bigint[] := ARRAY (
    SELECT
      jsonb_array_elements_text(j -> 'ids')::bigint);
  a outbox_active;
  st text;
BEGIN
  PERFORM
  FROM
    runtime
  WHERE
    target = t
    AND generation = (j ->> 'g')::bigint
    AND epoch = (j ->> 'epoch')::bigint
  FOR NO KEY UPDATE;
  IF NOT FOUND THEN
    RETURN;
  END IF;
  IF j ->> 'err' IS NULL THEN
    PERFORM
      _finish (t, ids, 'applied', j ->> 'reason');
    UPDATE
      runtime
    SET
      last_ack = clock_timestamp(),
      last_dispatch = clock_timestamp()
    WHERE
      target = t;
    RETURN;
  END IF;
  FOR a IN
  SELECT
    *
  FROM
    outbox_active
  WHERE
    target = t
    AND seq = ANY (ids)
    AND state != 'dead'
  ORDER BY
    seq
  FOR UPDATE LOOP
    st := CASE WHEN a.event_attempts >= 9 THEN
      'dead'
    ELSE
      'retry'
    END;
    UPDATE
      outbox_active
    SET
      state = st,
      reason = j ->> 'err',
      event_attempts = event_attempts + 1,
      total_attempts = total_attempts + 1,
      next_attempt_at = clock_timestamp() + make_interval(secs => least (30, 0.1 * power(2, a.event_attempts)))
    WHERE
      target = t
      AND seq = a.seq;
    UPDATE
      budget
    SET
      dead = dead + (st = 'dead')::int,
      retry = retry + (st = 'retry')::int - (a.state = 'retry')::int
    WHERE (scope = ''
      AND bucket = a.db_bucket)
      OR (scope = t
        AND bucket = a.target_bucket);
  END LOOP;
  UPDATE
    runtime
  SET
    event_errors = event_errors + 1,
    last_dispatch = clock_timestamp()
  WHERE
    target = t;
END
$$;

CREATE FUNCTION redis_async._clean ()
  RETURNS integer
  LANGUAGE plpgsql
  SECURITY DEFINER
  SET search_path = pg_catalog, redis_async, pg_temp
  AS $$
DECLARE
  a receipt_terminal;
  n int := 0;
  applied_window interval := coalesce((SELECT applied FROM retention_policy), interval '24 hours');
  retired_window interval := coalesce((SELECT retired FROM retention_policy), interval '168 hours');
BEGIN
  FOR a IN WITH due AS (
    SELECT
      target,
      seq
    FROM
      receipt_terminal
    WHERE
      state = 'applied'
      AND terminal_at <= statement_timestamp() - applied_window
    LIMIT 100
),
audit AS (
  SELECT
    target,
    seq
  FROM
    receipt_terminal
  WHERE
    state = 'retired'
    AND terminal_at <= statement_timestamp() - retired_window
  LIMIT 100)
DELETE FROM receipt_terminal t USING (
  SELECT
    *
  FROM
    due
  UNION ALL
  SELECT
    *
  FROM
    audit) x
WHERE (t.target, t.seq) = (x.target, x.seq)
RETURNING
  t.* LOOP
    UPDATE
      budget
    SET
      reserved = reserved - 1,
      applied = applied - (a.state = 'applied')::int,
      retired = retired - (a.state = 'retired')::int
    WHERE (scope = ''
      AND bucket = a.db_bucket)
      OR (scope = a.target
        AND bucket = a.target_bucket);
    n := n + 1;
  END LOOP;
  RETURN n;
END
$$;

CREATE FUNCTION redis_async.replay_dead_letter (target text, max_rows int DEFAULT 100)
  RETURNS integer
  LANGUAGE plpgsql
  SECURITY DEFINER
  SET search_path = pg_catalog, redis_async, pg_temp
  AS $$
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
  PERFORM
    _track ('@control', 0);
  FOR a IN
  SELECT
    *
  FROM
    outbox_active q
  WHERE
    q.target = $1
    AND state = 'dead'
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
      UPDATE
        budget
      SET
        dead = dead - 1
      WHERE (scope = ''
        AND bucket = a.db_bucket)
        OR (scope = $1
          AND bucket = a.target_bucket);
      n := n + 1;
    END LOOP;
  RETURN n;
END
$$;

CREATE FUNCTION redis_async._paused (t text)
  RETURNS void
  LANGUAGE plpgsql
  SET search_path = pg_catalog, redis_async, pg_temp
  AS $$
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
DECLARE
  a record;
  n int := 0;
BEGIN
  PERFORM
    _check_receipts ($1);
  IF $2 IS NULL OR $2 !~ '^[a-z][a-z0-9_]{0,63}$' THEN
    RAISE EXCEPTION 'use a short audit reason code';
  END IF;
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
BEGIN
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
DECLARE
  started bigint := _wait_begin (ms);
  d database_control;
  g bigint;
  s bigint;
  inactive boolean;
  current_action text;
  observed control_token;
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
      pg_sleep(0.01);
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

CREATE FUNCTION redis_async.stats (target text DEFAULT NULL)
  RETURNS TABLE (
    target_name text,
    fence_key text,
    pending bigint,
    retry bigint,
    dead bigint,
    applied bigint,
    retired bigint,
    active_bytes bigint,
    reserved_terminal_bytes bigint,
    oldest_pending timestamptz,
    oldest_retained_terminal_at timestamptz,
    last_ack timestamptz,
    next_retry timestamptz,
    failures integer,
    event_errors bigint,
    error_code text,
    generation bigint,
    sealed bigint,
    epoch bigint,
    in_flight boolean,
    database_state text,
    worker_pid integer,
    last_dispatch timestamptz,
    limits jsonb)
  LANGUAGE sql
  STABLE
  SECURITY DEFINER
  SET search_path = pg_catalog,
  redis_async,
  pg_temp
  AS $$
  SELECT
    r.target,
    '__pg_redis_async:' || d.instance || ':' || _database_oid() || ':' || r.target,
    (b.n - b.retry - b.dead)::bigint,
    b.retry::bigint,
    b.dead::bigint,
    b.applied::bigint,
    b.retired::bigint,
    b.bytes::bigint,
    (b.reserved * 256)::bigint,
    (
      SELECT
        min(a.created_at)
      FROM
        outbox_active a
      WHERE
        a.target = r.target
        AND a.state IN ('pending', 'retry')),
    (
      SELECT
        min(a.terminal_at)
      FROM
        receipt_terminal a
      WHERE
        a.target = r.target),
    r.last_ack,
    r.retry_at,
    r.net_failures,
    r.event_errors,
    r.error_code,
    r.generation,
    r.sealed,
    r.epoch,
    _in_flight (r.slot),
    d.desired,
    (
      SELECT
        pid
      FROM
        pg_locks
      WHERE
        locktype = 'advisory'
        AND DATABASE = (
          SELECT
            oid
          FROM
            pg_database
          WHERE
            datname = current_database())
          AND classid = 1970651250::oid
          AND objid = 0
          AND objsubid = 2
          AND granted
        LIMIT 1),
    r.last_dispatch,
    b.limits || jsonb_build_object('pool', (
      SELECT jsonb_build_object('min_pool_size', t.min_pool_size, 'max_pool_size', t.max_pool_size)
      FROM target t WHERE t.name=r.target))
  FROM
    runtime r
  CROSS JOIN database_control d
  CROSS JOIN LATERAL (
    SELECT
      sum(active) n,
      sum(retry) retry,
      sum(dead) dead,
      sum(applied) applied,
      sum(retired) retired,
      sum(bytes) bytes,
      sum(reserved) reserved,
      jsonb_build_object('active_rows', sum(max_rows), 'active_bytes', sum(max_bytes), 'terminal_rows', sum(max_terminal), 'terminal_bytes', sum(max_terminal_bytes)) limits
    FROM
      budget
    WHERE
      scope = r.target) b
WHERE
  ($1 IS NULL AND r.slot IS NOT NULL)
  OR r.target = $1
ORDER BY
  r.target
$$;

-- Database capacity counts even retired targets and never scans the live queue.
CREATE FUNCTION redis_async.database_stats ()
  RETURNS jsonb
  LANGUAGE sql
  STABLE
  SECURITY DEFINER
  SET search_path = pg_catalog, redis_async, pg_temp
  AS $$
  SELECT
    jsonb_build_object('retention', jsonb_build_object('applied', coalesce((SELECT applied FROM retention_policy), interval '24 hours')::text, 'retired', coalesce((SELECT retired FROM retention_policy), interval '168 hours')::text), 'state', d.desired, 'generation', d.generation, 'sealed', d.sealed, 'pending', b.active - b.retry - b.dead, 'retry', b.retry, 'dead', b.dead, 'applied', b.applied, 'retired', b.retired, 'active_bytes', b.bytes, 'reserved_terminal_bytes', b.reserved * 256, 'limits', b.limits, 'worker_clock',_worker_clock(),'target_failures', (
        SELECT
          coalesce(sum(total_failures), 0)
        FROM runtime), 'worker_pid', w.pid, 'worker_started', w.backend_start, 'allowlist', current_setting('pg_redis_async.databases', TRUE))
  FROM
    database_control d
  CROSS JOIN (
    SELECT
      sum(active) active,
      sum(bytes) bytes,
      sum(reserved) reserved,
      sum(retry) retry,
      sum(dead) dead,
      sum(applied) applied,
      sum(retired) retired,
      jsonb_build_object('active_rows', sum(max_rows), 'active_bytes', sum(max_bytes), 'terminal_rows', sum(max_terminal), 'terminal_bytes', sum(max_terminal_bytes)) limits
    FROM
      budget
    WHERE
      scope = '') b
  LEFT JOIN LATERAL (
    SELECT
      a.pid,
      a.backend_start
    FROM
      pg_locks l
      JOIN pg_stat_activity a USING (pid)
    WHERE
      a.datname = current_database()
      AND l.locktype = 'advisory'
      AND l.classid = 1970651250::oid
      AND l.objid = 0
      AND l.objsubid = 2
      AND l.granted
    LIMIT 1) w ON TRUE
$$;

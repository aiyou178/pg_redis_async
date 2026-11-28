-- Offline upgrade only: stop/fence delivery, remove this database from the
-- allowlist and restart PostgreSQL with the new library before ALTER EXTENSION.
SET LOCAL search_path = pg_catalog, redis_async, pg_temp;
ALTER TABLE redis_async.target
  ADD COLUMN min_pool_size integer NOT NULL DEFAULT 1,
  ADD COLUMN max_pool_size integer NOT NULL DEFAULT 1,
  ADD CHECK (min_pool_size >= 0 AND max_pool_size BETWEEN 1 AND 32 AND min_pool_size <= max_pool_size);

CREATE TABLE redis_async.retention_policy (
  singleton boolean PRIMARY KEY DEFAULT TRUE CHECK (singleton),
  applied interval NOT NULL CHECK (isfinite(applied) AND applied > interval '0' AND extract(year FROM applied)=0 AND extract(month FROM applied)=0 AND extract(day FROM applied)=0),
  retired interval NOT NULL CHECK (isfinite(retired) AND retired > interval '0' AND extract(year FROM retired)=0 AND extract(month FROM retired)=0 AND extract(day FROM retired)=0)
);
SELECT pg_catalog.pg_extension_config_dump('redis_async.retention_policy', '');
REVOKE ALL ON redis_async.retention_policy FROM PUBLIC;

CREATE OR REPLACE FUNCTION redis_async.set_target_pool (target text, min_pool_size integer, max_pool_size integer)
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

CREATE OR REPLACE FUNCTION redis_async.set_retention (applied interval, retired interval)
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

CREATE OR REPLACE FUNCTION redis_async._settings ()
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

CREATE OR REPLACE FUNCTION redis_async._clean ()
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

CREATE OR REPLACE FUNCTION redis_async.stats (target text DEFAULT NULL)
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

CREATE OR REPLACE FUNCTION redis_async.database_stats ()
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

REVOKE ALL ON FUNCTION redis_async.set_target_pool(text,integer,integer), redis_async.set_retention(interval,interval) FROM PUBLIC;

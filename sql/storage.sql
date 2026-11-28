-- Control file creates the locked extension schema. All durable state is LOGGED.
SET LOCAL search_path = pg_catalog, redis_async, pg_temp;

REVOKE ALL ON SCHEMA redis_async FROM PUBLIC;

CREATE TYPE redis_async.receipt AS (
  target text,
  seq bigint
);

CREATE TYPE redis_async.receipt_state AS (
  target text,
  seq bigint,
  status text,
  reason text,
  next_attempt_at timestamptz
);

CREATE TYPE redis_async.wait_result AS (
  outcome text,
  items redis_async.receipt_state[],
  elapsed_ms integer
);

CREATE TYPE redis_async.control_token AS (
  installation uuid,
  database_oid oid,
  target text,
  generation bigint,
  action text
);

CREATE TYPE redis_async.control_result AS (
  outcome text,
  observed redis_async.control_token
);

-- Template databases copy rows, but their physical database OIDs differ.
CREATE FUNCTION redis_async._database_oid() RETURNS oid LANGUAGE sql STABLE SET search_path=pg_catalog AS $$
 SELECT oid FROM pg_database WHERE datname=current_database()
$$;

CREATE TABLE redis_async.database_control (
  singleton boolean PRIMARY KEY DEFAULT TRUE CHECK (singleton),
  instance uuid NOT NULL DEFAULT gen_random_uuid (),
  desired text NOT NULL DEFAULT 'paused' CHECK (desired IN ('active', 'paused', 'stopped')),
  generation bigint NOT NULL DEFAULT 1,
  sealed bigint NOT NULL DEFAULT 0,
  reload_generation bigint NOT NULL DEFAULT 0
);

INSERT INTO redis_async.database_control DEFAULT VALUES; CREATE TABLE redis_async.target (
  name text PRIMARY KEY CHECK (name ~ '^[a-z][a-z0-9_]{0,47}$'),
  host text NOT NULL CHECK (length(host) BETWEEN 1 AND 253 AND host !~ '[[:space:]/@]'),
  port integer NOT NULL CHECK (port BETWEEN 1 AND 65535),
  db integer NOT NULL CHECK (db >= 0),
  tls text NOT NULL CHECK (tls IN ('verify_full', 'disabled')),
  server_name text NOT NULL,
  cred text CHECK (cred ~ '^[A-Za-z0-9_.-]{1,64}$'),
  ca text CHECK (ca ~ '^[A-Za-z0-9_.-]{1,64}$'),
  retired boolean NOT NULL DEFAULT FALSE,
  retirement_reason text,
  min_pool_size integer NOT NULL DEFAULT 1,
  max_pool_size integer NOT NULL DEFAULT 1,
  CHECK (min_pool_size >= 0 AND max_pool_size BETWEEN 1 AND 32 AND min_pool_size <= max_pool_size),
  CHECK (tls != 'disabled' OR ca IS NULL)
);

-- Empty means defaults; only explicit policy rows are dumped, avoiding a
-- default singleton collision during logical restore.
CREATE TABLE redis_async.retention_policy (
  singleton boolean PRIMARY KEY DEFAULT TRUE CHECK (singleton),
  applied interval NOT NULL CHECK (isfinite(applied) AND applied > interval '0' AND extract(year FROM applied)=0 AND extract(month FROM applied)=0 AND extract(day FROM applied)=0),
  retired interval NOT NULL CHECK (isfinite(retired) AND retired > interval '0' AND extract(year FROM retired)=0 AND extract(month FROM retired)=0 AND extract(day FROM retired)=0)
);

CREATE UNIQUE INDEX active_endpoint ON redis_async.target (host, port, db)
WHERE
  NOT retired;

CREATE TABLE redis_async.runtime (
  target text PRIMARY KEY REFERENCES redis_async.target (name),
  slot integer,
  enabled boolean NOT NULL DEFAULT FALSE,
  generation bigint NOT NULL DEFAULT 1,
  sealed bigint NOT NULL DEFAULT 1,
  epoch bigint NOT NULL DEFAULT 0,
  writer_epoch bigint NOT NULL DEFAULT 0,
  sealed_epoch bigint NOT NULL DEFAULT 0,
  net_failures integer NOT NULL DEFAULT 0,
  total_failures bigint NOT NULL DEFAULT 0,
  retry_at timestamptz,
  error_code text,
  last_ack timestamptz,
  last_dispatch timestamptz,
  event_errors bigint NOT NULL DEFAULT 0,
  secret_digest text,
  UNIQUE (slot),
  CHECK (slot BETWEEN 0 AND 15)
);

CREATE TABLE redis_async.script (
  name text NOT NULL,
  version text NOT NULL,
  compiled jsonb NOT NULL,
  digest text NOT NULL,
  prefixes text[] NOT NULL,
  PRIMARY KEY (name, version)
);

CREATE TABLE redis_async.projector_version (
  name text NOT NULL,
  version text NOT NULL,
  signature text NOT NULL,
  digest text NOT NULL,
  capabilities text[] NOT NULL,
  scripts text[] NOT NULL,
  PRIMARY KEY (name, version)
);

-- Policies are immutable snapshots. Enqueue captures the selected policy id.
CREATE TABLE redis_async.policy (
  id uuid PRIMARY KEY DEFAULT gen_random_uuid (),
  projector text NOT NULL,
  roles regrole[] NOT NULL,
  targets text[] NOT NULL,
  prefixes text[] NOT NULL
);

CREATE TABLE redis_async.projector (
  name text PRIMARY KEY,
  revision bigint NOT NULL DEFAULT 0,
  version text,
  policy uuid REFERENCES redis_async.policy (id),
  FOREIGN KEY (name, version) REFERENCES redis_async.projector_version (name, version)
);

CREATE TABLE redis_async.outbox_active (
  target text NOT NULL REFERENCES redis_async.target (name),
  seq bigint GENERATED ALWAYS AS IDENTITY (NO CYCLE),
  projector text NOT NULL,
  version text NOT NULL,
  revision bigint NOT NULL,
  policy uuid NOT NULL REFERENCES redis_async.policy (id),
  logical_key text NOT NULL,
  owner_role oid NOT NULL,
  state text NOT NULL DEFAULT 'pending' CHECK (state IN ('pending', 'retry', 'dead')),
  created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  next_attempt_at timestamptz NOT NULL DEFAULT '-infinity',
  event_attempts integer NOT NULL DEFAULT 0,
  total_attempts bigint NOT NULL DEFAULT 0,
  reason text,
  cost integer NOT NULL,
  db_bucket integer NOT NULL,
  target_bucket integer NOT NULL,
  PRIMARY KEY (target, seq),
  FOREIGN KEY (projector, version) REFERENCES redis_async.projector_version (name, version)
);

CREATE INDEX ready ON redis_async.outbox_active (target, next_attempt_at, seq)
WHERE
  state IN ('pending', 'retry');

CREATE INDEX oldest_pending ON redis_async.outbox_active (target, created_at)
WHERE
  state IN ('pending', 'retry');

CREATE INDEX identity_order ON redis_async.outbox_active (target, projector, logical_key, revision);

CREATE INDEX dead_items ON redis_async.outbox_active (target, seq)
WHERE
  state = 'dead';

CREATE VIEW redis_async.dead_letter AS
SELECT
  target,
  seq,
  projector,
  version,
  event_attempts,
  total_attempts,
  reason,
  created_at
FROM
  redis_async.outbox_active
WHERE
  state = 'dead';

CREATE TABLE redis_async.receipt_terminal (
  target text NOT NULL,
  seq bigint NOT NULL,
  owner_role oid NOT NULL,
  state text NOT NULL CHECK (state IN ('applied', 'retired')),
  terminal_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  reason text,
  db_bucket integer NOT NULL,
  target_bucket integer NOT NULL,
  PRIMARY KEY (target, seq)
);

CREATE INDEX expiry ON redis_async.receipt_terminal (state, terminal_at);

CREATE INDEX retained ON redis_async.receipt_terminal (target, terminal_at);

-- Each shard is an independent escrow; no shared enqueue-to-commit counter lock.
CREATE TABLE redis_async.budget (
  scope text NOT NULL,
  bucket integer NOT NULL,
  max_rows bigint NOT NULL,
  max_bytes bigint NOT NULL,
  max_terminal bigint NOT NULL,
  max_terminal_bytes bigint NOT NULL,
  active bigint NOT NULL DEFAULT 0,
  bytes bigint NOT NULL DEFAULT 0,
  reserved bigint NOT NULL DEFAULT 0,
  retry bigint NOT NULL DEFAULT 0,
  dead bigint NOT NULL DEFAULT 0,
  applied bigint NOT NULL DEFAULT 0,
  retired bigint NOT NULL DEFAULT 0,
  PRIMARY KEY (scope, bucket),
  CHECK (active BETWEEN 0 AND max_rows AND bytes BETWEEN 0 AND max_bytes AND reserved BETWEEN 0 AND max_terminal AND reserved * 256 <= max_terminal_bytes),
  CHECK (reserved = active + applied + retired AND retry >= 0 AND dead >= 0 AND retry + dead <= active AND applied >= 0 AND retired >= 0)
);

CREATE FUNCTION redis_async._init_budget (s text, n bigint)
  RETURNS void
  LANGUAGE sql
  SET search_path = pg_catalog, redis_async, pg_temp
  AS $$
  INSERT INTO budget (scope, bucket, max_rows, max_bytes, max_terminal, max_terminal_bytes)
  SELECT
    s,
    b,
    n / 16,
    n * 1536 / 16,
    n * 4 / 16,
    n * 4 * 256 / 16
  FROM
    generate_series(0, 15) b;
$$;

SELECT
  redis_async._init_budget ('', 262144);

CREATE FUNCTION redis_async._new_target ()
  RETURNS TRIGGER
  LANGUAGE plpgsql
  SET search_path = pg_catalog, redis_async, pg_temp
  AS $$
BEGIN
  IF NEW.retired THEN
    INSERT INTO runtime (target)
      VALUES (NEW.name);
  ELSE
    INSERT INTO runtime (target, slot)
      VALUES (NEW.name, (
          SELECT
            b
          FROM
            generate_series(0, 15) b
          WHERE
            NOT EXISTS (
              SELECT
              FROM
                runtime
              WHERE
                slot = b)
            ORDER BY
              b
            LIMIT 1));
    IF (
      SELECT
        slot IS NULL
      FROM
        runtime
      WHERE
        target = NEW.name) THEN
      RAISE EXCEPTION 'active target limit (16) exceeded';
    END IF;
  END IF;
  PERFORM
    _init_budget (NEW.name, 65536);
  RETURN NEW;
END
$$;

CREATE TRIGGER new_target
  AFTER INSERT ON redis_async.target
  FOR EACH ROW
  EXECUTE FUNCTION redis_async._new_target ();

-- A logical restore never restores an active sender, fence identity, queue, receipts or ownership slots.
SELECT
  pg_catalog.pg_extension_config_dump('redis_async.target', '');

SELECT
  pg_catalog.pg_extension_config_dump('redis_async.retention_policy', '');

SELECT
  pg_catalog.pg_extension_config_dump('redis_async.script', '');

SELECT
  pg_catalog.pg_extension_config_dump('redis_async.projector_version', '');

SELECT
  pg_catalog.pg_extension_config_dump('redis_async.policy', '');

SELECT
  pg_catalog.pg_extension_config_dump('redis_async.projector', '');

CREATE FUNCTION redis_async._track(text,bigint) RETURNS void LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE AS 'MODULE_PATHNAME','track_wrapper';
CREATE FUNCTION redis_async._local() RETURNS jsonb LANGUAGE C VOLATILE PARALLEL UNSAFE AS 'MODULE_PATHNAME','local_tickets_wrapper';
CREATE FUNCTION redis_async._compile(text) RETURNS jsonb LANGUAGE C STRICT AS 'MODULE_PATHNAME','compile_script_wrapper';
CREATE FUNCTION redis_async._in_flight(integer) RETURNS boolean LANGUAGE C STRICT VOLATILE AS 'MODULE_PATHNAME','in_flight_wrapper';
CREATE FUNCTION redis_async._monotonic_ms() RETURNS bigint LANGUAGE C VOLATILE AS 'MODULE_PATHNAME','monotonic_ms_wrapper';
CREATE FUNCTION redis_async._worker_clock() RETURNS jsonb LANGUAGE C VOLATILE AS 'MODULE_PATHNAME','worker_clock_wrapper';

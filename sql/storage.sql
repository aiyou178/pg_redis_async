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
  schema_abi integer NOT NULL DEFAULT 3,
  fence_started text NOT NULL DEFAULT lpad((extract(epoch FROM clock_timestamp())*1000000)::bigint::text,20,'0') || ':' || gen_random_uuid()::text
);

INSERT INTO redis_async.database_control DEFAULT VALUES; CREATE TABLE redis_async.target (
  name text PRIMARY KEY CHECK (name ~ '^[a-z][a-z0-9_]{0,47}$'),
  host text NOT NULL CHECK (length(host) BETWEEN 1 AND 253 AND host !~ '[[:space:]/@]'),
  port integer NOT NULL CHECK (port BETWEEN 1 AND 65535),
  db integer NOT NULL CHECK (db >= 0),
  tls text NOT NULL CHECK (tls IN ('verify_full', 'disabled')),
  server_name text NOT NULL,
  auth_mode text NOT NULL CHECK (auth_mode IN ('none','acl','password','unresolved')),
  requires_tls_material boolean NOT NULL,
  retired boolean NOT NULL DEFAULT FALSE,
  retirement_reason text,
  min_pool_size integer NOT NULL DEFAULT 1,
  max_pool_size integer NOT NULL DEFAULT 1,
  max_inflight_batches integer NOT NULL DEFAULT 1 CHECK(max_inflight_batches BETWEEN 1 AND 32 AND max_inflight_batches <= max_pool_size),
  eviction_check text NOT NULL DEFAULT 'strict' CHECK(eviction_check IN ('strict','best_effort','disabled')),
  fence_mode text NOT NULL DEFAULT 'strict_persistent' CHECK(fence_mode IN ('strict_persistent','auto_bootstrap_cache')),
  connect_timeout_ms integer NOT NULL DEFAULT 2000 CHECK(connect_timeout_ms BETWEEN 50 AND 60000),
  command_timeout_ms integer NOT NULL DEFAULT 2000 CHECK(command_timeout_ms BETWEEN 50 AND 60000),
  projection_timeout_ms integer NOT NULL DEFAULT 100 CHECK(projection_timeout_ms BETWEEN 1 AND 5000),
  max_event_attempts integer NOT NULL DEFAULT 10 CHECK(max_event_attempts BETWEEN 1 AND 1000),
  batch_rows integer NOT NULL DEFAULT 128 CHECK(batch_rows BETWEEN 1 AND 1024),
  batch_keys integer NOT NULL DEFAULT 32 CHECK(batch_keys BETWEEN 1 AND 128 AND batch_keys<=batch_rows),
  noop_verify_fence boolean NOT NULL DEFAULT false,
  CHECK (min_pool_size >= 0 AND max_pool_size BETWEEN 1 AND 32 AND min_pool_size <= max_pool_size),
  CHECK (tls != 'disabled' OR NOT requires_tls_material)
);

-- Only nonsecret requirements are dumpable. An explicit bare `none` can be
-- reconstructed by the target trigger without inventing a password or CA.
CREATE TABLE redis_async.destination_security (
  target text PRIMARY KEY REFERENCES redis_async.target(name),
  material text COLLATE "C" NOT NULL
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
  resync_required boolean NOT NULL DEFAULT false,
  cache_bootstrap text,
  config_errors bigint NOT NULL DEFAULT 0,
  total_applied bigint NOT NULL DEFAULT 0,
  total_coalesced bigint NOT NULL DEFAULT 0,
  total_batches bigint NOT NULL DEFAULT 0,
  total_reconnects bigint NOT NULL DEFAULT 0,
  metrics jsonb NOT NULL DEFAULT '{}',
  UNIQUE (slot),
  CHECK (slot BETWEEN 0 AND 15)
) WITH (fillfactor=50, autovacuum_vacuum_scale_factor=0.02);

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
  digest_mode text NOT NULL DEFAULT 'none' CHECK(digest_mode IN ('none','canonical')),
  capabilities text[] NOT NULL,
  scripts text[] NOT NULL,
  PRIMARY KEY (name, version)
);

-- Policies are immutable snapshots. Enqueue captures the selected policy id.
CREATE TABLE redis_async.policy (
  id uuid PRIMARY KEY DEFAULT gen_random_uuid (),
  projector text NOT NULL,
  roles text[] NOT NULL,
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
  db_bucket integer NOT NULL DEFAULT 0,
  target_bucket integer NOT NULL DEFAULT 0,
  PRIMARY KEY (target, seq),
  FOREIGN KEY (projector, version) REFERENCES redis_async.projector_version (name, version)
) WITH(fillfactor=70,autovacuum_vacuum_scale_factor=0.02,autovacuum_vacuum_threshold=1000);

CREATE INDEX ready ON redis_async.outbox_active (target, next_attempt_at, seq)
WHERE
  state IN ('pending', 'retry');

CREATE INDEX receipt_turn ON redis_async.outbox_active(target,(greatest(created_at,next_attempt_at)),seq) WHERE state IN ('pending','retry');

CREATE INDEX oldest_pending ON redis_async.outbox_active (target, created_at)
WHERE
  state IN ('pending', 'retry');

CREATE INDEX identity_order ON redis_async.outbox_active (target, projector, logical_key, revision) WHERE state IN ('pending','retry');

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
  db_bucket integer NOT NULL DEFAULT 0,
  target_bucket integer NOT NULL DEFAULT 0,
  PRIMARY KEY (target, seq, terminal_at)
) PARTITION BY RANGE(terminal_at);

CREATE INDEX expiry ON redis_async.receipt_terminal (state, terminal_at);

CREATE INDEX retained ON redis_async.receipt_terminal (target, terminal_at);

-- Config only: admission counters are atomic shared memory, never row-lock escrow.
CREATE TABLE redis_async.quota_policy (
  scope text PRIMARY KEY,
  active_rows bigint NOT NULL CHECK(active_rows>0),
  active_bytes bigint NOT NULL CHECK(active_bytes>0),
  terminal_rows bigint NOT NULL CHECK(terminal_rows>0),
  terminal_bytes bigint NOT NULL CHECK(terminal_bytes>=256),
  overflow text NOT NULL DEFAULT 'backpressure' CHECK(overflow IN ('backpressure','evict_oldest_applied','fail_open_resync')),
  minimum_retention interval NOT NULL DEFAULT interval '1 minute' CHECK(isfinite(minimum_retention) AND minimum_retention>=interval '0')
);
-- Internal runtime accounting, excluded from logical configuration dumps.
-- ACKs update inserts; deletion transactions update only their fixed PGPROC
-- slot. The latter is bounded by PostgreSQL's process capacity, not tx/PID count.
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
CREATE VIEW redis_async.terminal_partition_counts AS
 SELECT i.day,i.target,i.applied-coalesce(d.applied,0)::bigint applied,i.retired-coalesce(d.retired,0)::bigint retired
 FROM redis_async.terminal_partition_inserts i
 LEFT JOIN(SELECT day,target,sum(applied) applied,sum(retired) retired FROM redis_async.terminal_partition_deletes GROUP BY day,target)d USING(day,target);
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
 last_served_at timestamptz NOT NULL DEFAULT '-infinity',
 state text NOT NULL DEFAULT 'pending' CHECK(state IN ('pending','retry','dead')),
 created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 next_attempt_at timestamptz NOT NULL DEFAULT '-infinity',
 event_attempts integer NOT NULL DEFAULT 0,
 reason text,
 cost integer NOT NULL,
 PRIMARY KEY(target,projector,logical_key),
 FOREIGN KEY(projector,version) REFERENCES redis_async.projector_version(name,version)
) WITH(fillfactor=70,autovacuum_vacuum_scale_factor=0.02);
CREATE INDEX dirty_ready ON redis_async.dirty_set(target,next_attempt_at) WHERE state IN ('pending','retry');
CREATE INDEX dirty_turn ON redis_async.dirty_set(target,(greatest(created_at,last_served_at,next_attempt_at)),projector,logical_key) WHERE state IN ('pending','retry');
CREATE VIEW redis_async.dead_letter_detail AS
 SELECT target,seq,projector,version,revision,logical_key,event_attempts,total_attempts,reason AS error_subcode,created_at FROM redis_async.outbox_active WHERE state='dead';
CREATE VIEW redis_async.dirty_dead_letter AS SELECT * FROM redis_async.dirty_set WHERE state='dead';
CREATE FUNCTION redis_async._init_budget(s text,n bigint) RETURNS void LANGUAGE plpgsql SET search_path=pg_catalog AS $$ BEGIN RETURN; END $$;

CREATE FUNCTION redis_async._new_target ()
  RETURNS TRIGGER
  LANGUAGE plpgsql
  SET search_path = pg_catalog, redis_async, pg_temp
  AS $$
#variable_conflict use_column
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
  IF NOT NEW.retired AND NEW.auth_mode='none' AND NOT NEW.requires_tls_material THEN
    INSERT INTO destination_security(target,material) VALUES(NEW.name,'{"auth": "none"}');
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

SELECT pg_catalog.pg_extension_config_dump('redis_async.quota_policy','');
SELECT pg_catalog.pg_extension_config_dump('redis_async.access_policy','');
SELECT pg_catalog.pg_extension_config_dump('redis_async.security_policy','');
CREATE FUNCTION redis_async._quota_ready(text) RETURNS boolean LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE AS 'MODULE_PATHNAME','quota_ready_wrapper';
CREATE FUNCTION redis_async._quota_seed(text,bigint,bigint,bigint,bigint,bigint,bigint) RETURNS void LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE AS 'MODULE_PATHNAME','quota_seed_wrapper';
CREATE FUNCTION redis_async._quota_reserve(text,bigint,bigint,bigint) RETURNS boolean LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE AS 'MODULE_PATHNAME','quota_reserve_wrapper';
CREATE FUNCTION redis_async._quota_try_reserve(text,bigint,bigint,bigint) RETURNS integer LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE AS 'MODULE_PATHNAME','quota_try_reserve_wrapper';
CREATE FUNCTION redis_async._quota_release(text,bigint,bigint,bigint) RETURNS void LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE AS 'MODULE_PATHNAME','quota_release_wrapper';
CREATE FUNCTION redis_async._quota_limits(text,bigint,bigint,bigint) RETURNS void LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE AS 'MODULE_PATHNAME','quota_limits_wrapper';
CREATE FUNCTION redis_async._quota_usage(text) RETURNS jsonb LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE AS 'MODULE_PATHNAME','quota_usage_wrapper';
CREATE FUNCTION redis_async._wait_generation() RETURNS bigint LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE AS 'MODULE_PATHNAME','wait_generation_wrapper';
CREATE FUNCTION redis_async._wait_change(bigint,integer) RETURNS void LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE AS 'MODULE_PATHNAME','wait_change_wrapper';
CREATE FUNCTION redis_async._subscribe_receipts(text[],bigint[]) RETURNS void LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE AS 'MODULE_PATHNAME','subscribe_receipts_wrapper';
CREATE FUNCTION redis_async._unsubscribe_receipts() RETURNS void LANGUAGE C VOLATILE PARALLEL UNSAFE AS 'MODULE_PATHNAME','unsubscribe_receipts_wrapper';
CREATE FUNCTION redis_async._receipt_notice(text,bigint[]) RETURNS void LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE AS 'MODULE_PATHNAME','receipt_notice_wrapper';
CREATE FUNCTION redis_async._receipt_generation() RETURNS bigint LANGUAGE C VOLATILE PARALLEL UNSAFE AS 'MODULE_PATHNAME','receipt_generation_wrapper';
CREATE FUNCTION redis_async._receipt_lookup() RETURNS void LANGUAGE C VOLATILE PARALLEL UNSAFE AS 'MODULE_PATHNAME','receipt_lookup_wrapper';
CREATE FUNCTION redis_async._wait_receipts(bigint,integer) RETURNS void LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE AS 'MODULE_PATHNAME','wait_receipts_wrapper';
CREATE FUNCTION redis_async._caller_role() RETURNS oid LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE AS 'MODULE_PATHNAME','caller_role_wrapper';

CREATE FUNCTION redis_async._quota_state(text,bigint,bigint,bigint,bigint,bigint) RETURNS void LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE AS 'MODULE_PATHNAME','quota_state_wrapper';
CREATE FUNCTION redis_async._quota_seed_states(text,bigint,bigint,bigint,bigint,bigint) RETURNS void LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE AS 'MODULE_PATHNAME','quota_seed_states_wrapper';
CREATE FUNCTION redis_async._quota_clean(text,bigint) RETURNS void LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE AS 'MODULE_PATHNAME','quota_clean_wrapper';

CREATE FUNCTION redis_async._quota_publish(text) RETURNS void LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE AS 'MODULE_PATHNAME','quota_publish_wrapper';
CREATE FUNCTION redis_async._quota_unreserve(text,bigint,bigint,bigint) RETURNS void LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE AS 'MODULE_PATHNAME','quota_unreserve_wrapper';
CREATE FUNCTION redis_async._quota_scope_created(text) RETURNS void LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE AS 'MODULE_PATHNAME','quota_scope_created_wrapper';
CREATE FUNCTION redis_async._ledger_slot() RETURNS integer LANGUAGE C STABLE PARALLEL UNSAFE AS 'MODULE_PATHNAME','ledger_slot_wrapper';
CREATE FUNCTION redis_async._shared_capacity() RETURNS jsonb LANGUAGE C VOLATILE PARALLEL UNSAFE AS 'MODULE_PATHNAME','shared_capacity_wrapper';

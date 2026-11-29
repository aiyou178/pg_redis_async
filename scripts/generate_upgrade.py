#!/usr/bin/env python3
"""Regenerate the unreleased ABI-2 upgrade from its authoritative SQL sources.

This only writes an upgrade file. It never connects to PostgreSQL or runs tests.
"""

from pathlib import Path
import re

root = Path(__file__).resolve().parents[1]
storage = (root / "sql/storage.sql").read_text()
s = """-- Additive ABI-2 migration. Seal and stop delivery before replacing the library.
-- Pending/dead receipts and dirty identities are retained; never retag a release.
SET LOCAL search_path=pg_catalog,redis_async,pg_temp;
LOCK TABLE redis_async.outbox_active,redis_async.receipt_terminal,redis_async.runtime IN ACCESS EXCLUSIVE MODE;
ALTER TABLE redis_async.database_control
 ADD COLUMN schema_abi integer NOT NULL DEFAULT 2,
 ADD COLUMN fence_started text NOT NULL DEFAULT lpad((extract(epoch FROM clock_timestamp())*1000000)::bigint::text,20,'0')||':'||gen_random_uuid()::text;
"""
for table, start, end in [
    ("target", "  max_inflight_batches", "  CHECK (min_pool_size"),
    ("runtime", "  resync_required", "  UNIQUE (slot)"),
]:
    part = storage[storage.index("CREATE TABLE redis_async." + table) :]
    part = part[part.index(start) : part.index(end)].strip().rstrip(",")
    for line in part.splitlines():
        s += (
            f"ALTER TABLE redis_async.{table} ADD COLUMN "
            + line.strip().rstrip(",")
            + ";\n"
        )
s += """ALTER TABLE redis_async.runtime SET(fillfactor=50,autovacuum_vacuum_scale_factor=0.02);
ALTER TABLE redis_async.outbox_active SET(fillfactor=70,autovacuum_vacuum_scale_factor=0.02,autovacuum_vacuum_threshold=1000);
DO $$
BEGIN
 IF EXISTS(SELECT FROM redis_async.projector_version v JOIN pg_proc p ON p.oid=to_regprocedure(v.signature) WHERE NOT EXISTS(SELECT FROM unnest(p.proconfig) c WHERE c LIKE 'search_path=%' AND c !~ '(\\$user|pg_temp)')) THEN
  RAISE EXCEPTION 'registered projectors require a pinned search_path before upgrade'
   USING HINT='For every registered function, ALTER FUNCTION schema.function(text,jsonb) SET search_path = pg_catalog, trusted_schema. Exclude $user and pg_temp, then retry ALTER EXTENSION UPDATE.';
 END IF;
END
$$;
CREATE FUNCTION redis_async._upgrade_role_names(regrole[]) RETURNS text[] LANGUAGE sql SET search_path=pg_catalog AS $$ SELECT ARRAY(SELECT r.rolname::text FROM unnest($1) x JOIN pg_roles r ON r.oid=x::oid) $$;
ALTER TABLE redis_async.policy ALTER COLUMN roles TYPE text[] USING redis_async._upgrade_role_names(roles);
DROP FUNCTION redis_async._upgrade_role_names(regrole[]);
ALTER TABLE redis_async.projector_version ADD COLUMN digest_mode text NOT NULL DEFAULT 'none' CHECK(digest_mode IN ('none','canonical'));
DROP INDEX redis_async.identity_order;
CREATE INDEX identity_order ON redis_async.outbox_active(target,projector,logical_key,revision) WHERE state IN('pending','retry');
ALTER TABLE redis_async.outbox_active ALTER COLUMN db_bucket SET DEFAULT 0,ALTER COLUMN target_bucket SET DEFAULT 0;
"""
# New config/dirty tables and views precede their functions.
for name in [
    "quota_policy",
    "terminal_partition_inserts",
    "terminal_partition_deletes",
    "resync_state",
    "access_policy",
    "security_policy",
    "dirty_set",
]:
    s += re.search(
        r"CREATE TABLE redis_async\." + name + r" \(.*?;\n", storage, re.S
    ).group()
s += re.search(
    r"CREATE VIEW redis_async\.terminal_partition_counts AS.*?;\n", storage, re.S
).group()
s += """DO $$
BEGIN
 IF EXISTS(SELECT FROM redis_async.budget GROUP BY scope HAVING sum(max_terminal_bytes)<256) THEN
  RAISE EXCEPTION 'terminal_bytes must be at least 256 before upgrade'
   USING HINT='Increase each affected scope with configure_limits under the previous SQL version, then retry ALTER EXTENSION UPDATE.';
 END IF;
END
$$;
"""
s += "INSERT INTO redis_async.quota_policy(scope,active_rows,active_bytes,terminal_rows,terminal_bytes) SELECT scope,sum(max_rows),sum(max_bytes),sum(max_terminal),sum(max_terminal_bytes) FROM redis_async.budget GROUP BY scope;\n"
s += """ALTER TABLE redis_async.receipt_terminal RENAME TO receipt_terminal_legacy;
ALTER INDEX redis_async.receipt_terminal_pkey RENAME TO receipt_terminal_legacy_pkey;
ALTER INDEX redis_async.expiry RENAME TO receipt_terminal_legacy_expiry;
ALTER INDEX redis_async.retained RENAME TO receipt_terminal_legacy_retained;
"""
s += re.search(
    r"CREATE TABLE redis_async\.receipt_terminal \(.*?;\n", storage, re.S
).group()
s += """CREATE INDEX expiry ON redis_async.receipt_terminal(state,terminal_at);
CREATE INDEX retained ON redis_async.receipt_terminal(target,terminal_at);
DO $$
DECLARE d date;n text;
BEGIN
 FOR d IN SELECT DISTINCT (terminal_at AT TIME ZONE 'UTC')::date FROM redis_async.receipt_terminal_legacy LOOP
  n:='receipt_'||to_char(d,'YYYYMMDD');
  EXECUTE format('CREATE TABLE redis_async.%I PARTITION OF redis_async.receipt_terminal FOR VALUES FROM (%L) TO (%L)',n,d::text||' 00:00:00+00',(d+1)::text||' 00:00:00+00');
 END LOOP;
END
$$;
INSERT INTO redis_async.receipt_terminal SELECT * FROM redis_async.receipt_terminal_legacy;
INSERT INTO redis_async.terminal_partition_inserts SELECT (terminal_at AT TIME ZONE 'UTC')::date,target,count(*) FILTER(WHERE state='applied'),count(*) FILTER(WHERE state='retired') FROM redis_async.receipt_terminal GROUP BY 1,2;
DROP TABLE redis_async.receipt_terminal_legacy;
DROP TABLE redis_async.budget;
"""
for line in storage.splitlines():
    if line.startswith("CREATE FUNCTION redis_async._") and "LANGUAGE C" in line:
        s += line.replace("CREATE FUNCTION", "CREATE OR REPLACE FUNCTION", 1) + "\n"
for match in re.finditer(
    r"CREATE (?:INDEX dirty_ready|VIEW redis_async\.(?:dead_letter_detail|dirty_dead_letter)).*?;\n",
    storage,
    re.S,
):
    s += match.group()
for file in ["config.sql", "api.sql", "sender.sql"]:
    content = (
        (root / "sql" / file)
        .read_text()
        .replace("CREATE FUNCTION", "CREATE OR REPLACE FUNCTION")
    )
    s += "\n" + content
s += """
DROP FUNCTION IF EXISTS redis_async._reserve(text,integer);
CREATE OR REPLACE FUNCTION redis_async._init_budget(s text,n bigint) RETURNS void LANGUAGE plpgsql AS $$ BEGIN RETURN; END $$;
"""
for name in ["quota_policy", "access_policy", "security_policy"]:
    s += f"SELECT pg_catalog.pg_extension_config_dump('redis_async.{name}','');\n"
s += "\n" + (root / "sql/grants.sql").read_text()
(root / "sql/pg_redis_async--0.0.2--0.2.0.sql").write_text(s)

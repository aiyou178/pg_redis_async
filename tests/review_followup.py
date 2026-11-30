"""R12–R22 real disposable-cluster regressions. These are testcases, not results."""

import concurrent.futures
import json
import socket
import time
from datetime import datetime, timedelta, timezone

from boundaries import eventually


class RedisWire:
    """RESP2 test client; commands/secrets are never printed on failures."""

    def __init__(self, port, password):
        self.socket = socket.create_connection(("127.0.0.1", port), timeout=5)
        self.reader = self.socket.makefile("rb")
        assert self.command("AUTH", password) == b"OK"

    @staticmethod
    def packed(*args):
        args = [str(a).encode() for a in args]
        return b"*%d\r\n" % len(args) + b"".join(
            b"$%d\r\n" % len(a) + a + b"\r\n" for a in args
        )

    def reply(self):
        line = self.reader.readline()
        if not line:
            raise EOFError("test Redis connection closed")
        if line[:1] == b"$":
            size = int(line[1:])
            if size < 0:
                return None
            return self.reader.read(size + 2)[:-2]
        if line[:1] == b"*":
            return [self.reply() for _ in range(int(line[1:]))]
        if line[:1] == b"-":
            raise RuntimeError("test Redis command rejected")
        return line[1:-2]

    def command(self, *args):
        self.socket.sendall(self.packed(*args))
        return self.reply()

    def close(self):
        self.reader.close()
        self.socket.close()


def cumulative_statistics(c, q, require_autovacuum):
    """A34: only the live sender has inserted the first terminal receipt."""
    worker = q("SELECT worker_pid FROM redis_async.stats('a')")
    partition = q(
        "SELECT tableoid::regclass::text FROM redis_async.receipt_terminal LIMIT 1"
    )
    assert partition
    # No admin writes or worker replacement can publish the sender's pending
    # counters on its behalf. Stop enqueueing and watch its idle loop flush.
    eventually(
        lambda: q(
            "SELECT n_tup_ins FROM pg_stat_all_tables WHERE relid=%s::regclass",
            partition,
        )
        >= 1
    )
    assert q("SELECT worker_pid FROM redis_async.stats('a')") == worker
    if require_autovacuum:
        from psycopg import sql

        c.execute("ALTER SYSTEM SET autovacuum_naptime='1s'")
        c.execute("SELECT pg_reload_conf()")
        table = q("SELECT relname FROM pg_class WHERE oid=%s::regclass", partition)
        c.execute(
            sql.SQL(
                "ALTER TABLE {}.{} SET (autovacuum_vacuum_insert_threshold=0, autovacuum_vacuum_insert_scale_factor=0, autovacuum_analyze_threshold=0, autovacuum_analyze_scale_factor=0)"
            ).format(sql.Identifier("redis_async"), sql.Identifier(table))
        )
    print(
        "PASS live sender publishes cumulative DML statistics without new enqueue",
        flush=True,
    )
    return worker, partition


def autonomous_vacuum(c, q, fixture):
    """The functional fixture uses a one-second autovacuum naptime."""
    worker, partition = fixture
    eventually(
        lambda: q(
            "SELECT autovacuum_count>0 AND autoanalyze_count>0 FROM pg_stat_all_tables WHERE relid=%s::regclass",
            partition,
        ),
        seconds=30,
    )
    assert q("SELECT worker_pid FROM redis_async.stats('a')") == worker
    from psycopg import sql

    table = q("SELECT relname FROM pg_class WHERE oid=%s::regclass", partition)
    c.execute(
        sql.SQL(
            "ALTER TABLE {}.{} RESET (autovacuum_vacuum_insert_threshold, autovacuum_vacuum_insert_scale_factor, autovacuum_analyze_threshold, autovacuum_analyze_scale_factor)"
        ).format(sql.Identifier("redis_async"), sql.Identifier(table))
    )
    c.execute("ALTER SYSTEM RESET autovacuum_naptime")
    c.execute("SELECT pg_reload_conf()")
    print(
        "PASS autovacuum and autoanalyze observe live sender-only receipt writes",
        flush=True,
    )


def launcher_startup(connect):
    """R12: the launcher has no database session, even with a missing name."""
    with connect("postgres") as c:

        def launcher():
            return c.execute(
                "SELECT pid,datname FROM pg_stat_activity WHERE backend_type='pg_redis_async launcher'"
            ).fetchone()

        eventually(lambda: launcher() is not None)
        pid, database = launcher()
        assert database is None
        # Bound lock waits separately from the time PostgreSQL spends copying
        # and syncing a healthy template database on a busy test machine.
        c.execute("SET lock_timeout='1500ms'; SET statement_timeout='30s'")
        c.execute("CREATE DATABASE review_launcher_template")
        c.execute("DROP DATABASE review_launcher_template")
        c.execute("ALTER SYSTEM SET pg_redis_async.databases='review_missing_database'")
        c.execute("SELECT pg_reload_conf()")
        time.sleep(2)
        assert launcher() == (pid, None)
        c.execute("CREATE DATABASE review_missing_database")
        c.execute("ALTER SYSTEM SET pg_redis_async.databases=''")
        c.execute("SELECT pg_reload_conf()")
        c.execute("DROP DATABASE review_missing_database WITH (FORCE)")
    print(
        "PASS launcher shared-catalog discovery without a template/maintenance database",
        flush=True,
    )


def pipeline_delay(relay, creds):
    """R18/B01: a burst of 32 commands pays propagation once, not 32 sleeps."""
    password = json.loads(creds.read_bytes())["credentials"]["b"]["password"]
    old_delay = relay.delay
    client = RedisWire(relay.port, password)
    try:
        relay.delay = 0.02  # 40ms round trip; serial emulation would take 1.28s.
        started = time.monotonic()
        client.socket.sendall(b"".join(client.packed("PING") for _ in range(32)))
        assert [client.reply() for _ in range(32)] == [b"PONG"] * 32
        elapsed = time.monotonic() - started
        assert elapsed < 0.25, ("pipeline propagation seconds", elapsed)
    finally:
        client.close()
        relay.delay = old_delay


def partitions(c, connect, q, enqueue, wait, control, quiescent):
    """R14: timestamp-boundary routing and nonblocking maintenance under readers."""
    assert quiescent(control("a", False)) == "quiescent"
    first = enqueue(c, "a", "review_day_before")
    second = enqueue(c, "a", "review_day_after")
    before = datetime(2040, 1, 1, 23, 59, 59, 999999, tzinfo=timezone.utc)
    after = before + timedelta(microseconds=1)
    with connect(auto=False) as reader:
        reader.execute("SELECT 1 FROM redis_async.receipt_terminal LIMIT 1")
        started = time.monotonic()
        for ticket, at in ((first, before), (second, after)):
            assert (
                q(
                    "SELECT redis_async._finish_at('a',ARRAY[%s]::bigint[],'applied',NULL,%s)",
                    ticket,
                    at,
                )
                == 1
            )
            assert (
                q(
                    "SELECT terminal_at FROM redis_async.receipt_terminal WHERE target='a' AND seq=%s",
                    ticket,
                )
                == at
            )
        assert time.monotonic() - started < 1
        expired = enqueue(c, "a", "review_expired_partition")
        past = datetime.now(timezone.utc) - timedelta(days=10)
        q(
            "SELECT redis_async._finish_at('a',ARRAY[%s]::bigint[],'applied',NULL,%s)",
            expired,
            past,
        )
        expired_partition = "redis_async.receipt_" + past.strftime("%Y%m%d")
        assert q("SELECT redis_async._maintain_partitions()") == 0
        assert q("SELECT to_regclass(%s) IS NOT NULL", expired_partition)
        assert wait("b", enqueue(c, "b", "one"), 1000) == "applied"
        time.sleep(1.6)
        reader.commit()
    c.execute("SELECT redis_async._maintain_partitions()")
    assert q("SELECT to_regclass(%s) IS NULL", expired_partition)
    assert (
        q(
            "SELECT count(*) FROM redis_async.receipt_terminal WHERE target='a' AND seq=%s",
            expired,
        )
        == 0
    )
    assert q(
        "SELECT coalesce(sum(applied+retired),0)::bigint FROM redis_async.terminal_partition_counts"
    ) == q("SELECT count(*) FROM redis_async.receipt_terminal")
    control("a", True)


def quotas(c, connect, q, enqueue, wait, control, quiescent):
    """R15: new scopes, immediate reservation undo, and target-local trimming."""
    # Create a target while writers already hold RowExclusive on the old queue.
    with connect(auto=False) as first, connect(auto=False) as second:
        tickets = [
            enqueue(first, "a", "review_new_scope_1"),
            enqueue(second, "a", "review_new_scope_2"),
        ]
        c.execute(
            "SELECT redis_async.configure_target('review_new','review-new.invalid')"
        )
        c.execute(
            "SELECT redis_async.register_projector('review_new','v1','demo.item_v1(text,jsonb)')"
        )
        c.execute(
            "SELECT redis_async.configure_projector_policy('review_new',ARRAY['postgres']::regrole[],ARRAY['review_new'],ARRAY['demo:'])"
        )
        c.execute("SELECT redis_async.activate_projector('review_new','v1')")

        def add(db):
            return db.execute(
                "SELECT (redis_async.enqueue('review_new','review_new','key')).seq"
            ).fetchone()[0]

        with concurrent.futures.ThreadPoolExecutor(2) as pool:
            futures = [pool.submit(add, db) for db in (first, second)]
            new_tickets = [future.result(2) for future in futures]
        first.commit()
        second.commit()
    assert all(wait("a", ticket) == "applied" for ticket in tickets)
    c.execute(
        "SELECT redis_async.retire_receipts(ARRAY(SELECT ('review_new',x)::redis_async.receipt FROM unnest(%s::bigint[]) x),'review_fixture')",
        (new_tickets,),
    )
    c.execute("SELECT redis_async.retire_target('review_new','review_fixture')")

    assert quiescent(control("a", False)) == "quiescent"
    old_a = q("SELECT active_rows FROM redis_async._limits('a')")
    old_db = q("SELECT active_rows FROM redis_async._limits('')")
    held = enqueue(c, "a", "review_full")
    try:
        active_a = q("SELECT (redis_async._quota_usage('a')->>'active_rows')::bigint")
        active_db = q("SELECT (redis_async._quota_usage('')->>'active_rows')::bigint")
        c.execute(
            "SELECT redis_async.configure_limits(jsonb_build_object('active_rows',%s),'a')",
            (active_a,),
        )
        c.execute(
            "SELECT redis_async.configure_limits(jsonb_build_object('active_rows',%s))",
            (active_db + 2,),
        )
        c.execute("SELECT redis_async.set_overflow_policy('a','fail_open_resync')")
        with connect(auto=False) as overflowing:
            for _ in range(100):
                assert enqueue(overflowing, "a", "review_omitted") is None
            assert (
                q("SELECT (redis_async._quota_usage('')->>'active_rows')::bigint")
                == active_db
            )
            assert wait("b", enqueue(c, "b", "one"), 1000) == "applied"
            time.sleep(1.6)
            overflowing.commit()
    finally:
        c.execute(
            "SELECT redis_async.configure_limits(jsonb_build_object('active_rows',%s),'a')",
            (old_a,),
        )
        c.execute(
            "SELECT redis_async.configure_limits(jsonb_build_object('active_rows',%s))",
            (old_db,),
        )
        c.execute("SELECT redis_async.set_overflow_policy('a','backpressure')")
        c.execute("SELECT redis_async.acknowledge_resync('a')")
        control("a", True)
    assert wait("a", held) == "applied"

    # Use a fresh disabled scope so a small terminal quota is deterministic.
    c.execute(
        "SELECT redis_async.configure_target('review_trim','review-trim.invalid')"
    )
    c.execute(
        "SELECT redis_async.configure_projector_policy('review_new',ARRAY['postgres']::regrole[],ARRAY['review_trim'],ARRAY['demo:'])"
    )
    ids = [
        q("SELECT (redis_async.enqueue('review_trim','review_new','old')).seq")
        for _ in range(2)
    ]
    c.execute(
        "SELECT redis_async._finish_at('review_trim',%s::bigint[],'applied',NULL,clock_timestamp()-interval '2 minutes')",
        (ids,),
    )
    c.execute(
        "SELECT redis_async.configure_limits('{\"terminal_rows\":2,\"terminal_bytes\":512}','review_trim')"
    )
    c.execute(
        "SELECT redis_async.set_overflow_policy('review_trim','evict_oldest_applied','0 seconds')"
    )
    with connect(auto=False) as trimming:
        ticket = trimming.execute(
            "SELECT (redis_async.enqueue('review_trim','review_new','new')).seq"
        ).fetchone()[0]
        assert ticket is not None
        assert wait("b", enqueue(c, "b", "one"), 1000) == "applied"
        time.sleep(1.6)
        assert wait("b", enqueue(c, "b", "one"), 1000) == "applied"
        trimming.commit()
    c.execute(
        "SELECT redis_async.retire_receipts(ARRAY[('review_trim',%s)::redis_async.receipt],'review_fixture')",
        (ticket,),
    )
    c.execute("SELECT redis_async.retire_target('review_trim','review_fixture')")


def runtime(c, connect, q, enqueue, wait, relay, control, quiescent):
    """R18: stale-generation cleanup and transaction-level projection aborts."""
    relay.fault("late_write")
    ticket = enqueue(c, "b", "one")
    assert relay.hit.wait(10)
    assert quiescent(control("b", False)) == "quiescent"
    assert not q("SELECT in_flight FROM redis_async.stats('b')")
    relay.release.set()
    control("b", True)
    assert wait("b", ticket) == "applied"

    assert quiescent(control("a", False)) == "quiescent"
    definition = q(
        "SELECT pg_get_functiondef('redis_async._evaluate(jsonb)'::regprocedure)"
    )
    before = q(
        "SELECT (redis_async.database_stats()#>>'{worker_clock,total_spi_aborts}')::bigint"
    )
    try:
        c.execute(
            "CREATE OR REPLACE FUNCTION redis_async._evaluate(j jsonb) RETURNS jsonb LANGUAGE plpgsql SET search_path=pg_catalog AS $$ BEGIN RAISE EXCEPTION 'outer projection transaction abort' USING ERRCODE='55P03';END $$"
        )
        tickets = [enqueue(c, "a", f"review_outer_{i}") for i in range(3)]
        control("a", True)
        eventually(
            lambda: q(
                "SELECT (redis_async.database_stats()#>>'{worker_clock,total_spi_aborts}')::bigint"
            )
            > before
        )
        assert (
            q(
                "SELECT coalesce(sum(event_attempts),0)::int FROM redis_async.outbox_active WHERE seq=ANY(%s::bigint[])",
                tickets,
            )
            == 0
        )
    finally:
        c.execute(definition)
    assert all(wait("a", ticket) == "applied" for ticket in tickets)


def wire_plans(c, q, enqueue, wait, redis, relay, control, quiescent):
    """R17: real Lua version ordering, argument caps, TTL and Redis 6.0 expiry."""
    c.execute(
        "CREATE TABLE demo.review_plan(k text PRIMARY KEY,p jsonb);GRANT SELECT ON demo.review_plan TO redis_async_sender"
    )
    c.execute(
        "CREATE FUNCTION demo.review_plan(text,jsonb) RETURNS jsonb LANGUAGE sql STABLE SET search_path=pg_catalog AS $$ SELECT p FROM demo.review_plan WHERE k=$1 $$"
    )
    c.execute(
        "SELECT redis_async.register_projector('review_wire','v1','demo.review_plan(text,jsonb)')"
    )
    c.execute(
        "SELECT redis_async.configure_projector_policy('review_wire',ARRAY['postgres']::regrole[],ARRAY['a','b'],ARRAY['demo:'])"
    )
    c.execute("SELECT redis_async.activate_projector('review_wire','v1')")

    def run(key, plan, target="a"):
        c.execute(
            "INSERT INTO demo.review_plan VALUES(%s,%s::jsonb) ON CONFLICT(k) DO UPDATE SET p=excluded.p",
            (key, json.dumps(plan)),
        )
        return q("SELECT (redis_async.enqueue(%s,'review_wire',%s)).seq", target, key)

    redis(0, "SET", "demo:review_version", "00005")
    ticket = run(
        "version",
        {
            "min_version": {"key": "demo:review_version", "value": "10"},
            "operations": [
                {
                    "kind": "set",
                    "key": "demo:review_value",
                    "value": "new",
                    "expiry": {"kind": "none"},
                }
            ],
        },
    )
    assert wait("a", ticket) == "applied"
    assert redis(0, "GET", "demo:review_version") == "10"
    assert redis(0, "GET", "demo:review_value") == "new"
    absolute = run(
        "absolute",
        {
            "operations": [
                {
                    "kind": "set",
                    "key": "demo:review_absolute",
                    "value": "expired",
                    "expiry": {"kind": "absolute", "unix_ms": 1},
                }
            ]
        },
        "b",
    )
    assert wait("b", absolute) == "applied" and not redis(
        1, "GET", "demo:review_absolute"
    )
    redis(0, "JSON.SET", "demo:review_json", "$", '{"n":1}')
    redis(0, "PEXPIRE", "demo:review_json", 60000)
    subpath = {
        "operations": [
            {
                "kind": "json_set",
                "key": "demo:review_json",
                "path": "$.n",
                "value": 2,
                "expiry": {"kind": "none"},
            }
        ]
    }
    assert wait("a", run("subpath", subpath)) == "applied"
    assert int(redis(0, "PTTL", "demo:review_json")) > 0
    subpath["operations"][0]["expiry"] = {"kind": "persist"}
    assert wait("a", run("persist", subpath)) == "applied"
    assert redis(0, "PTTL", "demo:review_json") == "-1"
    count = relay.counts["EVALSHA"]
    too_many = run(
        "many_fields",
        {
            "operations": [
                {
                    "kind": "hset",
                    "key": "demo:review_hash",
                    "fields": {str(i): "v" for i in range(257)},
                }
            ]
        },
        "b",
    )
    eventually(
        lambda: q("SELECT reason FROM redis_async.outbox_active WHERE seq=%s", too_many)
        == "plan_limit_exceeded"
    )
    assert relay.counts["EVALSHA"] == count
    assert quiescent(control("b", False)) == "quiescent"
    c.execute(
        "SELECT redis_async.retire_receipts(ARRAY[('b',%s)::redis_async.receipt],'review_fixture')",
        (too_many,),
    )
    control("b", True)
    relay.inject(b"ERR bloom filter error", repeat=True)
    healthy = enqueue(c, "b", "one")
    try:
        eventually(
            lambda: q(
                "SELECT reason FROM redis_async.outbox_active WHERE seq=%s", healthy
            )
            == "redis_uncertain"
        )
        assert (
            q(
                "SELECT event_attempts FROM redis_async.outbox_active WHERE seq=%s",
                healthy,
            )
            == 0
        )
    finally:
        relay.error = None
    assert wait("b", healthy) == "applied"


def cache_and_waits(c, connect, q, enqueue, wait, redis, relay, control, quiescent):
    """R16: transition, real bootstrap, lost reply witness, acknowledgement, latches."""
    assert quiescent(control("b", False)) == "quiescent"
    fence = q("SELECT fence_key FROM redis_async.stats('b')")
    c.execute(
        "SELECT redis_async.set_target_options('b','{\"fence_mode\":\"auto_bootstrap_cache\"}')"
    )
    control("b", True)
    assert (
        wait("b", enqueue(c, "b", "one")) == "applied"
    )  # sealed decimal token is accepted.
    assert not q(
        "SELECT (limits->>'resync_required')::bool FROM redis_async.stats('b')"
    )
    assert quiescent(control("b", False)) == "quiescent"
    redis(1, "DEL", fence, fence + ":cold")
    relay.fault("lost_install")
    control("b", True)
    assert relay.hit.wait(10)
    # A later install sees the cold witness even though the bootstrap reply was lost.
    assert wait("b", enqueue(c, "b", "one")) == "applied"
    relay.release.set()
    assert q("SELECT (limits->>'resync_required')::bool FROM redis_async.stats('b')")
    assert quiescent(control("b", False)) == "quiescent"
    c.execute("SELECT redis_async.acknowledge_resync('b')")
    control("b", True)
    assert wait("b", enqueue(c, "b", "one")) == "applied"
    assert not q(
        "SELECT (limits->>'resync_required')::bool FROM redis_async.stats('b')"
    )

    # Keep the xid of the exact seal. Later metrics updates can replace runtime.xmin.
    c.execute("""CREATE TABLE demo.review_seal_commit(generation bigint PRIMARY KEY);
        CREATE FUNCTION demo.record_review_seal() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN INSERT INTO demo.review_seal_commit VALUES(NEW.sealed); RETURN NULL; END $$;
        CREATE TRIGGER review_seal_commit AFTER UPDATE OF sealed ON redis_async.runtime
        FOR EACH ROW WHEN (NEW.target='b' AND NEW.sealed=NEW.generation AND OLD.sealed<>NEW.sealed)
        EXECUTE FUNCTION demo.record_review_seal()""")
    relay.fault("late_install")
    token = control("b", False)
    assert relay.hit.wait(10)
    with concurrent.futures.ThreadPoolExecutor(1) as pool:

        def waiter():
            with connect() as db:
                pid = db.info.backend_pid
                future_pid.append(pid)
                return db.execute(
                    """WITH wake AS MATERIALIZED (
                         SELECT (redis_async.wait_quiescent(%s,5000)).outcome)
                       SELECT outcome,clock_timestamp() FROM wake""",
                    (token,),
                ).fetchone()

        future_pid = []
        future = pool.submit(waiter)
        eventually(
            lambda: future_pid
            and q(
                "SELECT wait_event_type='Extension' FROM pg_stat_activity WHERE pid=%s",
                future_pid[0],
            )
        )
        relay.release.set()
        outcome, finished = future.result(5)
        sealed = q(
            """SELECT pg_xact_commit_timestamp(xmin) FROM demo.review_seal_commit
               WHERE generation=(%s::redis_async.control_token).generation""",
            token,
        )
        wake_ms = (finished - sealed).total_seconds() * 1000
        assert outcome == "quiescent" and 0 <= wake_ms < 50, (outcome, wake_ms)
        print(f"R16 seal commit record to PostgreSQL waiter return: {wake_ms:.3f} ms")
    c.execute("""DROP TRIGGER review_seal_commit ON redis_async.runtime;
        DROP FUNCTION demo.record_review_seal(); DROP TABLE demo.review_seal_commit""")
    redis(1, "SET", fence, "0" * 20)
    redis(1, "DEL", fence + ":cold")
    c.execute(
        "SELECT redis_async.set_target_options('b','{\"fence_mode\":\"strict_persistent\"}')"
    )
    control("b", True)
    assert wait("b", enqueue(c, "b", "one")) == "applied"

    # Worker-stop waiter must wake on advisory unlock, after _db_seal's commit.
    with concurrent.futures.ThreadPoolExecutor(1) as pool:
        relay.fault("late_install")
        db_control = q("SELECT redis_async.request_worker_stop()::text")
        assert relay.hit.wait(10)
        stop_pid = []

        def stopped():
            with connect() as db:
                stop_pid.append(db.info.backend_pid)
                return db.execute(
                    "SELECT (redis_async.wait_worker_stopped(%s,5000)).outcome",
                    (db_control,),
                ).fetchone()[0], time.monotonic()

        result = pool.submit(stopped)
        eventually(
            lambda: stop_pid
            and q(
                "SELECT wait_event_type='Extension' FROM pg_stat_activity WHERE pid=%s",
                stop_pid[0],
            )
        )
        relay.release.set()
        eventually(
            lambda: q("SELECT sealed=generation FROM redis_async.database_control")
        )
        sealed = time.monotonic()
        outcome, finished = result.result(5)
        assert outcome == "stopped" and max(0, finished - sealed) < 0.05
    c.execute("SELECT redis_async.request_worker_start()")
    assert wait("a", enqueue(c, "a", "one")) == "applied"


def dns_failover(c, q, wait, control, quiescent, relay, dns_hosts, nss):
    """R17: private nss_wrapper DNS map, never host-wide resolver configuration."""
    if not nss:
        print(
            "UNEXECUTED DNS failover: libnss_wrapper unavailable on this host",
            flush=True,
        )
        return
    c.execute(
        "SELECT redis_async.configure_target('review_dns','pgra-cache.invalid',%s,3,'disabled',NULL,NULL,'b')",
        (relay.port,),
    )
    c.execute(
        "SELECT redis_async.configure_projector_policy('review_wire',ARRAY['postgres']::regrole[],ARRAY['review_dns'],ARRAY['demo:'])"
    )
    fence = q("SELECT fence_key FROM redis_async.stats('review_dns')")
    password = json.loads((dns_hosts.parent / "credentials.json").read_bytes())[
        "credentials"
    ]["b"]["password"]
    admin = RedisWire(relay.upstream, password)
    try:
        admin.command("SELECT", 3)
        admin.command("SET", fence, "0" * 20)
        control("review_dns", True)
        ticket = q(
            "SELECT (redis_async.enqueue('review_dns','review_wire','absolute')).seq"
        )
        eventually(
            lambda: q("SELECT error_code FROM redis_async.stats('review_dns')")
            == "connect"
        )
        dns_hosts.write_text(
            "127.0.0.1 localhost\n::1 localhost\n127.0.0.1 pgra-cache.invalid\n"
        )
        started = time.monotonic()
        assert wait("review_dns", ticket, 5000) == "applied"
        assert time.monotonic() - started < 5
        assert quiescent(control("review_dns", False)) == "quiescent"
        c.execute("SELECT redis_async.retire_target('review_dns','review_fixture')")
    finally:
        admin.close()


def run(
    c,
    connect,
    q,
    enqueue,
    wait,
    redis,
    relay,
    control,
    quiescent,
    creds,
    dns_hosts,
    nss,
):
    pipeline_delay(relay, creds)
    partitions(c, connect, q, enqueue, wait, control, quiescent)
    quotas(c, connect, q, enqueue, wait, control, quiescent)
    runtime(c, connect, q, enqueue, wait, relay, control, quiescent)
    wire_plans(c, q, enqueue, wait, redis, relay, control, quiescent)
    cache_and_waits(c, connect, q, enqueue, wait, redis, relay, control, quiescent)
    dns_failover(c, q, wait, control, quiescent, relay, dns_hosts, nss)
    on_demand_pool(c, q, enqueue, wait, relay, creds, control, quiescent)
    from review_second_round import run as second_round

    second_round(c, connect, q, enqueue, wait, relay, control, quiescent)
    from review_admission import run as admission_races

    admission_races(connect)
    resource_lifetime(c, connect, q)
    print(
        "PASS review follow-up partition/quota/cache/wait/runtime/wire regressions",
        flush=True,
    )


def resource_lifetime(c, connect, q):
    """R18: extension scopes and dropped-database hot slots are reusable."""
    baseline = q("SELECT (redis_async._shared_capacity()->>'database_slots_used')::int")
    c.execute("CREATE DATABASE review_recreate")
    try:
        with connect("review_recreate") as db:
            for _ in range(4):
                db.execute("CREATE EXTENSION pg_redis_async")
                db.execute(
                    "SELECT redis_async.configure_target('scope','scope.invalid')"
                )
                assert (
                    db.execute(
                        "SELECT (redis_async._shared_capacity()->>'database_quota_scopes_used')::int"
                    ).fetchone()[0]
                    == 2
                )
                db.execute("DROP EXTENSION pg_redis_async")
    finally:
        c.execute("DROP DATABASE review_recreate WITH (FORCE)")
    eventually(
        lambda: q(
            "SELECT (redis_async._shared_capacity()->>'database_slots_used')::int"
        )
        <= baseline
    )


def on_demand_pool(c, q, enqueue, wait, relay, creds, control, quiescent):
    """R17/R19: an extra on-demand socket preserves auth/fenced, with no idle wait."""
    password = json.loads(creds.read_bytes())["credentials"]["b"]["password"]
    admin = RedisWire(relay.upstream, password)
    admin.command("SELECT", 3)
    fence = q("SELECT fence_key FROM redis_async.stats('b')")
    c.execute("CREATE TABLE demo.review_pool_errors(code text)")
    c.execute(
        "CREATE FUNCTION demo.review_pool_error() RETURNS trigger LANGUAGE plpgsql AS $$BEGIN IF NEW.target='b' AND NEW.error_code IS NOT NULL THEN INSERT INTO demo.review_pool_errors VALUES(NEW.error_code);END IF;RETURN NEW;END$$;CREATE TRIGGER review_pool_error BEFORE UPDATE ON redis_async.runtime FOR EACH ROW EXECUTE FUNCTION demo.review_pool_error()"
    )
    c.execute("SELECT redis_async.set_target_pool('b',0,2)")
    c.execute(
        "SELECT redis_async.set_target_options('b','{\"max_inflight_batches\":2,\"batch_keys\":1}')"
    )
    assert wait("b", enqueue(c, "b", "one")) == "applied"
    try:
        for error in ("auth", "fenced"):
            assert quiescent(control("b", False)) == "quiescent"
            control("b", True)
            assert wait("b", enqueue(c, "b", "one")) == "applied"
            c.execute("TRUNCATE demo.review_pool_errors")
            # Hold the existing socket's first batch. A disjoint identity must
            # create a second physical socket in this same fenced pool epoch.
            relay.fault("late_write")
            held = enqueue(c, "b", "review_pool_held_" + error)
            assert relay.hit.wait(10)
            if error == "auth":
                admin.command(
                    "ACL",
                    "SETUSER",
                    "default",
                    "resetpass",
                    ">review-temporary-password",
                )
            else:
                admin.command("DEL", fence)
            ticket = enqueue(c, "b", "one")
            eventually(
                lambda: q(
                    "SELECT EXISTS(SELECT FROM demo.review_pool_errors WHERE code=%s)",
                    error,
                )
            )
            assert (
                q(
                    "SELECT event_attempts FROM redis_async.outbox_active WHERE seq=%s",
                    ticket,
                )
                == 0
            )
            if error == "auth":
                admin.command("ACL", "SETUSER", "default", "resetpass", ">" + password)
            else:
                admin.command("SET", fence, "0" * 20)
            # Install a fresh PG epoch before allowing the old held request to
            # reach Redis. Closing a TCP socket alone is not the safety proof.
            assert wait("b", ticket) == "applied"
            assert wait("b", held) == "applied"
            relay.release.set()
            assert relay.executed.wait(5)
            assert not q(
                "SELECT EXISTS(SELECT FROM demo.review_pool_errors WHERE code='pool_checkout_timeout')"
            )
    finally:
        relay.release.set()
        admin.command("ACL", "SETUSER", "default", "resetpass", ">" + password)
        admin.close()
        c.execute(
            "DROP TRIGGER review_pool_error ON redis_async.runtime;DROP FUNCTION demo.review_pool_error();DROP TABLE demo.review_pool_errors"
        )
        c.execute("SELECT redis_async.set_target_pool('b',2,2)")
        c.execute(
            "SELECT redis_async.set_target_options('b','{\"max_inflight_batches\":1,\"batch_keys\":32}')"
        )
    assert quiescent(control("b", False)) == "quiescent"
    control("b", True)

"""R20–R21 on the harness's disposable PostgreSQL/Redis only. Not test results."""

import concurrent.futures
import json
import time

from boundaries import eventually


def fixture(c, name):
    c.execute("SELECT redis_async.configure_target(%s,%s)", (name, name + ".invalid"))
    c.execute(
        "SELECT redis_async.register_projector(%s,'v1','demo.item_v1(text,jsonb)')",
        (name,),
    )
    c.execute(
        "SELECT redis_async.configure_projector_policy(%s,ARRAY['postgres']::regrole[],ARRAY[%s],ARRAY['demo:'])",
        (name, name),
    )
    c.execute("SELECT redis_async.activate_projector(%s,'v1')", (name,))


def private_credits(c, connect, q):
    """R20: actual delete/replacement and private limit raises across sessions.

    admission.rs additionally forces the precise between-CAS/recheck interleaving;
    this service case exercises SQL transactions, credits and rollback journals.
    """
    name = "review_credits"
    fixture(c, name)
    ids = [
        q("SELECT (redis_async.enqueue(%s,%s,%s)).seq", name, name, f"seed_{n}")
        for n in range(6)
    ]
    c.execute(
        "SELECT redis_async._finish_at(%s,%s::bigint[],'applied',NULL,clock_timestamp()-interval '2 minutes')",
        (name, ids),
    )
    c.execute(
        'SELECT redis_async.configure_limits(\'{"active_rows":32,"terminal_rows":10,"terminal_bytes":2560}\',%s)',
        (name,),
    )
    for mode in ("credits", "limit"):
        with connect(auto=False) as a, connect(auto=False) as b:
            if mode == "credits":
                assert (
                    a.execute(
                        "SELECT redis_async._trim_applied(%s,4)", (name,)
                    ).fetchone()[0]
                    == 4
                )
            else:
                a.execute(
                    'SELECT redis_async.configure_limits(\'{"terminal_rows":20,"terminal_bytes":5120}\',%s)',
                    (name,),
                )
            ticket = b.execute(
                "SELECT (redis_async.enqueue(%s,%s,'concurrent')).seq", (name, name)
            ).fetchone()[0]
            assert ticket is not None
            a.execute(
                "SELECT redis_async.enqueue_batch(%s,%s,ARRAY(SELECT 'replacement_'||n FROM generate_series(1,%s)n))",
                (name, name, 4 if mode == "credits" else 8),
            )
            # The shared total legitimately exceeds the public limit while A's
            # deletion credit or raised limit is private and B is still open.
            assert (
                q(
                    "SELECT (redis_async._quota_usage(%s)->>'reserved_terminal_rows')::bigint",
                    name,
                )
                > 10
            )
            a.rollback()
            assert (
                b.execute(
                    "SELECT (redis_async._quota_usage(%s)->>'reserved_terminal_rows')::bigint",
                    (name,),
                ).fetchone()[0]
                == 7
            )
            b.rollback()
    assert (
        q(
            "SELECT (redis_async._quota_usage(%s)->>'reserved_terminal_rows')::bigint",
            name,
        )
        == 6
    )
    c.execute("SELECT redis_async.retire_target(%s,'review_fixture')", (name,))


def same_target_eviction(c, connect, q, enqueue, wait, relay):
    """R20: today's same-target delete ledger cannot block a sender ACK."""
    assert wait("b", enqueue(c, "b", "one")) == "applied"
    relay.fault("late_write")
    held = enqueue(c, "b", "review_same_target_ack")
    assert relay.hit.wait(10)
    aborts = q("SELECT (redis_async._worker_clock()->>'total_spi_aborts')::bigint")
    try:
        with connect(auto=False) as older, connect(auto=False) as trimming:
            # Across a UTC boundary, old partitions must not fill the bounded
            # eviction window and turn this into a different-day ledger test.
            older.execute(
                "SELECT seq FROM redis_async.receipt_terminal WHERE target='b' AND terminal_at<date_trunc('day',clock_timestamp() AT TIME ZONE 'UTC') AT TIME ZONE 'UTC' FOR UPDATE"
            )
            count = trimming.execute(
                "SELECT (redis_async._quota_usage('b')->>'reserved_terminal_rows')::bigint"
            ).fetchone()[0]
            assert count >= 2
            trimming.execute(
                "SELECT redis_async.configure_limits(jsonb_build_object('terminal_rows',%s,'terminal_bytes',%s),'b')",
                (count, count * 256),
            )
            trimming.execute(
                "SELECT redis_async.set_overflow_policy(NULL,'backpressure','0 seconds')"
            )
            trimming.execute(
                "SELECT redis_async.set_overflow_policy('b','evict_oldest_applied','0 seconds')"
            )
            today = trimming.execute(
                "SELECT count(*) FROM redis_async.receipt_terminal WHERE target='b' AND state='applied' AND terminal_at>=date_trunc('day',clock_timestamp() AT TIME ZONE 'UTC') AT TIME ZONE 'UTC'"
            ).fetchone()[0]
            assert today > 0
            own = enqueue(trimming, "b", "review_held_eviction")
            assert own is not None
            assert trimming.execute(
                "SELECT EXISTS(SELECT FROM redis_async.terminal_partition_deletes WHERE target='b' AND day=(clock_timestamp() AT TIME ZONE 'UTC')::date AND writer=redis_async._ledger_slot() AND applied>0)"
            ).fetchone()[0]
            relay.release.set()
            assert wait("b", held, 1000) == "applied"
            time.sleep(1.6)  # Keep deletion ledger locks past sender lock_timeout.
            assert (
                q("SELECT (redis_async._worker_clock()->>'total_spi_aborts')::bigint")
                == aborts
            )
            trimming.rollback()
    finally:
        relay.release.set()
    assert q(
        "SELECT coalesce(sum(applied+retired),0)::bigint FROM redis_async.terminal_partition_counts"
    ) == q("SELECT count(*) FROM redis_async.receipt_terminal")


def database_eviction(c, connect, q):
    """R20: an empty target can reclaim another target under DB overflow policy."""
    a, b = "review_db_full", "review_db_empty"
    for name in (a, b):
        fixture(c, name)
    ids = [
        q("SELECT (redis_async.enqueue(%s,%s,%s)).seq", a, a, f"old_{n}")
        for n in range(3)
    ]
    c.execute(
        "SELECT redis_async._finish_at(%s,%s::bigint[],'applied',NULL,clock_timestamp()-interval '2 minutes')",
        (a, ids),
    )
    try:
        with connect(auto=False) as tx:
            # Protect all other proof histories, including retired scopes, so
            # the fallback must respect each target's floor and reclaim A only.
            tx.execute(
                "INSERT INTO redis_async.quota_policy SELECT l.scope,l.active_rows,l.active_bytes,l.terminal_rows,l.terminal_bytes,l.overflow,interval '36500 days' FROM redis_async.target t CROSS JOIN LATERAL redis_async._limits(t.name) l WHERE true ON CONFLICT(scope) DO UPDATE SET minimum_retention=excluded.minimum_retention"
            )
            tx.execute(
                "SELECT redis_async.set_overflow_policy(%s,'backpressure','0 seconds')",
                (a,),
            )
            tx.execute(
                "SELECT redis_async.set_overflow_policy(NULL,'evict_oldest_applied','0 seconds')"
            )
            count = tx.execute(
                "SELECT (redis_async._quota_usage('')->>'reserved_terminal_rows')::bigint"
            ).fetchone()[0]
            tx.execute(
                "SELECT redis_async.configure_limits(jsonb_build_object('terminal_rows',%s,'terminal_bytes',%s))",
                (count, count * 256),
            )
            before = tx.execute(
                "SELECT count(*) FROM redis_async.receipt_terminal WHERE target<>%s",
                (a,),
            ).fetchone()[0]
            assert (
                tx.execute(
                    "SELECT count(*) FROM redis_async.receipt_terminal WHERE target=%s",
                    (b,),
                ).fetchone()[0]
                == 0
            )
            assert (
                tx.execute(
                    "SELECT (redis_async.enqueue(%s,%s,'cross_target')).seq", (b, b)
                ).fetchone()[0]
                is not None
            )
            assert (
                tx.execute(
                    "SELECT count(*) FROM redis_async.receipt_terminal WHERE target=%s",
                    (a,),
                ).fetchone()[0]
                < 3
            )
            assert (
                tx.execute(
                    "SELECT count(*) FROM redis_async.receipt_terminal WHERE target<>%s",
                    (a,),
                ).fetchone()[0]
                == before
            )
            tx.rollback()
    finally:
        for name in (a, b):
            c.execute("SELECT redis_async.retire_target(%s,'review_fixture')", (name,))


def configuration_serialization(c, connect, q):
    """Concurrent partial settings merge against the last committed policy."""
    old = q("SELECT to_jsonb(l) FROM redis_async._limits('a')l")
    try:
        with concurrent.futures.ThreadPoolExecutor(1) as pool:
            with connect(auto=False) as first:
                first.execute(
                    "SELECT redis_async.configure_limits(jsonb_build_object('active_rows',%s),'a')",
                    (old["active_rows"] + 17,),
                )
                second_pid = []

                def update():
                    with connect() as second:
                        second_pid.append(second.info.backend_pid)
                        second.execute(
                            "SELECT redis_async.configure_limits(jsonb_build_object('terminal_rows',%s,'terminal_bytes',%s),'a')",
                            (old["terminal_rows"] + 19, old["terminal_bytes"] + 4864),
                        )

                result = pool.submit(update)
                eventually(
                    lambda: second_pid
                    and q(
                        "SELECT wait_event_type='Lock' FROM pg_stat_activity WHERE pid=%s",
                        second_pid[0],
                    )
                )
                first.commit()
                result.result(5)
        limits = q("SELECT to_jsonb(l) FROM redis_async._limits('a')l")
        assert limits["active_rows"] == old["active_rows"] + 17
        assert limits["terminal_rows"] == old["terminal_rows"] + 19
        assert limits["terminal_bytes"] == old["terminal_bytes"] + 4864
    finally:
        c.execute(
            "SELECT redis_async.configure_limits(%s::jsonb,'a')",
            (
                json.dumps(
                    {
                        k: old[k]
                        for k in (
                            "active_rows",
                            "active_bytes",
                            "terminal_rows",
                            "terminal_bytes",
                        )
                    }
                ),
            ),
        )


def stop_start(c, q, enqueue, wait):
    """R21: commit start after the sender's final stopped settings snapshot."""
    original = q("SELECT pg_get_functiondef('redis_async._settings()'::regprocedure)")
    c.execute(
        original.replace(
            "CREATE OR REPLACE FUNCTION redis_async._settings()",
            "CREATE OR REPLACE FUNCTION demo.review_settings_snapshot()",
            1,
        )
    )
    gate = 1970651270
    c.execute("SELECT pg_advisory_lock(%s,0)", (gate,))
    locked = True
    try:
        c.execute(
            f"""CREATE OR REPLACE FUNCTION redis_async._settings() RETURNS jsonb LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $fn$
DECLARE v jsonb;
BEGIN
 v:=demo.review_settings_snapshot();
 IF v->>'desired'='stopped' AND v->>'sealed'=v->>'generation' THEN
  PERFORM pg_advisory_lock({gate},0);PERFORM pg_advisory_unlock({gate},0);
 END IF;
 RETURN v;
END $fn$"""
        )
        c.execute("SELECT redis_async.request_worker_stop()")
        eventually(
            lambda: q(
                "SELECT EXISTS(SELECT FROM pg_locks WHERE locktype='advisory' AND classid=%s::oid AND objid=0 AND objsubid=2 AND NOT granted)",
                gate,
            )
        )
        c.execute("SELECT redis_async.request_worker_start()")
        c.execute("SELECT pg_advisory_unlock(%s,0)", (gate,))
        locked = False
        assert wait("a", enqueue(c, "a", "one"), 5000) == "applied"
        assert q("SELECT desired='active' FROM redis_async.database_control")
    finally:
        if locked:
            c.execute("SELECT pg_advisory_unlock(%s,0)", (gate,))
        c.execute(original)
        c.execute("DROP FUNCTION demo.review_settings_snapshot()")
        c.execute("SELECT redis_async.request_worker_start()")


def scope_rollback(c, connect, q):
    """R21: top-level aborts and slot reuse, in addition to pgTAP savepoints."""
    c.execute("SELECT redis_async._quota_init()")
    before = q(
        "SELECT (redis_async._shared_capacity()->>'database_quota_scopes_used')::int"
    )
    with connect(auto=False) as tx:
        for n in range(32):
            tx.execute(
                "SELECT redis_async.configure_target(%s,%s)",
                (f"review_abort_{n}", f"review-abort-{n}.invalid"),
            )
            tx.rollback()
            assert (
                q(
                    "SELECT (redis_async._shared_capacity()->>'database_quota_scopes_used')::int"
                )
                == before
            )
    fixture(c, "review_reused_scope")
    assert (
        q(
            "SELECT (redis_async._quota_usage('review_reused_scope')->>'active_rows')::bigint"
        )
        == 0
    )
    c.execute(
        "SELECT redis_async.retire_target('review_reused_scope','review_fixture')"
    )


def deferred_target(c, q, enqueue, wait, control, quiescent):
    """R21: a lone locally deferred target keeps short active-work sweep waits."""
    assert quiescent(control("b", False)) == "quiescent"
    assert quiescent(control("a", False)) == "quiescent"
    original = q(
        "SELECT pg_get_functiondef('redis_async._evaluate(jsonb)'::regprocedure)"
    )
    try:
        c.execute(
            "CREATE OR REPLACE FUNCTION redis_async._evaluate(j jsonb) RETURNS jsonb LANGUAGE plpgsql SET search_path=pg_catalog AS $$BEGIN RAISE EXCEPTION 'defer fixture' USING ERRCODE='55P03';END$$"
        )
        ticket = enqueue(c, "a", "review_deferred")
        before = q("SELECT (redis_async._worker_clock()->>'total_spi_aborts')::bigint")
        control("a", True)
        eventually(
            lambda: q(
                "SELECT (redis_async._worker_clock()->>'total_spi_aborts')::bigint"
            )
            > before
        )
        sweeps = []
        until = time.monotonic() + 1.5
        while time.monotonic() < until:
            sweep = q(
                "SELECT (redis_async._worker_clock()->>'last_sweep_unix_ms')::bigint"
            )
            if not sweeps or sweeps[-1] != sweep:
                sweeps.append(sweep)
            time.sleep(0.005)
        assert len(sweeps) >= 10
        assert max(b - a for a, b in zip(sweeps, sweeps[1:])) < 200
        assert (
            q(
                "SELECT event_attempts FROM redis_async.outbox_active WHERE seq=%s",
                ticket,
            )
            == 0
        )
    finally:
        c.execute(original)
        control("a", True)
        control("b", True)
    assert wait("a", ticket) == "applied"


def run(c, connect, q, enqueue, wait, relay, control, quiescent):
    private_credits(c, connect, q)
    same_target_eviction(c, connect, q, enqueue, wait, relay)
    database_eviction(c, connect, q)
    configuration_serialization(c, connect, q)
    stop_start(c, q, enqueue, wait)
    scope_rollback(c, connect, q)
    deferred_target(c, q, enqueue, wait, control, quiescent)

"""Concurrency regressions for R23–R25 on the private PG/Redis fixture."""

import concurrent.futures
from pathlib import Path
from queue import Queue

import psycopg

from boundaries import eventually


def targeted_waits(c, connect, q, enqueue, control, quiescent):
    assert quiescent(control("a", False)) == "quiescent"
    assert quiescent(control("b", False)) == "quiescent"
    first = enqueue(c, "a", "notice_one")
    second = enqueue(c, "b", "notice_two")
    unrelated = enqueue(c, "a", "unrelated")

    def counters():
        return q("SELECT redis_async._shared_capacity()")

    def waiting():
        with connect() as waiter:
            return waiter.execute(
                """SELECT (redis_async.wait_synced(ARRAY[('a',%s)::redis_async.receipt,
                   ('b',%s)::redis_async.receipt],10000)).outcome""",
                (first, second),
            ).fetchone()[0]

    with concurrent.futures.ThreadPoolExecutor(1) as executor:
        task = executor.submit(waiting)
        eventually(lambda: counters()["receipt_subscribers"] == 1)
        before = counters()["receipt_wakes"]
        with connect(auto=False) as aborted:
            aborted.execute(
                "SELECT redis_async._finish('a',ARRAY[%s]::bigint[],'applied',NULL)",
                (first,),
            )
            aborted.rollback()
        q("SELECT redis_async._clean()")
        q(
            "SELECT redis_async._finish('a',ARRAY[%s]::bigint[],'applied',NULL)",
            unrelated,
        )
        assert counters()["receipt_wakes"] == before
        q("SELECT redis_async._finish('b',ARRAY[%s]::bigint[],'applied',NULL)", second)
        eventually(lambda: counters()["receipt_wakes"] > before)
        assert not task.done()
        q("SELECT redis_async._finish('a',ARRAY[%s]::bigint[],'applied',NULL)", first)
        assert task.result(timeout=5) == "applied"
    assert counters()["receipt_subscribers"] == 0
    with c.transaction():
        many = c.execute(
            "SELECT redis_async.enqueue_batch('a','item',ARRAY(SELECT 'interest_'||i FROM generate_series(1,1024)i))::text"
        ).fetchone()[0]
    assert (
        q(
            "SELECT cardinality((redis_async.wait_synced(%s::redis_async.receipt[],1)).items)",
            many,
        )
        == 1024
    )
    assert (
        q(
            "SELECT redis_async.retire_receipts(%s::redis_async.receipt[],'review')",
            many,
        )
        == 1024
    )
    control("a", True)
    control("b", True)
    print(
        "PASS exact multi-target waits ignore unrelated and rolled-back transitions",
        flush=True,
    )


def live_fairness(c, q, enqueue, wait, redis, relay, control, quiescent):
    for mode in ("ticket", "dirty"):
        assert quiescent(control("b", False)) == "quiescent"
        q(
            "SELECT redis_async.set_target_options('b','{\"batch_keys\":1,\"max_inflight_batches\":1}')"
        )
        hot, cold = f"fair_hot_{mode}", f"fair_cold_{mode}"
        c.execute("INSERT INTO demo.item VALUES(%s,'hot'),(%s,'cold')", (hot, cold))
        q("SELECT redis_async.mark_dirty('b','item',%s)", hot)
        relay.steps = steps = Queue()
        try:
            control("b", True)
            request, reply, release = steps.get(timeout=10)
            assert hot.encode() in request and not reply.startswith(b"-")
            q("SELECT redis_async.mark_dirty('b','item',%s)", hot)
            if mode == "ticket":
                ticket = enqueue(c, "b", cold)
            else:
                q("SELECT redis_async.mark_dirty('b','item',%s)", cold)
            release.set()
            for _ in range(2):
                request, reply, release = steps.get(timeout=5)
                assert not reply.startswith(b"-")
                if cold.encode() in request:
                    release.set()
                    break
                assert hot.encode() in request
                q("SELECT redis_async.mark_dirty('b','item',%s)", hot)
                release.set()
            else:
                raise AssertionError("cold key missed both dispatches")
        finally:
            relay.steps = None
        if mode == "ticket":
            assert wait("b", ticket) == "applied"
        eventually(lambda: redis(1, "GET", f"demo:{cold}") == "cold")
        eventually(
            lambda: not q(
                "SELECT EXISTS(SELECT FROM redis_async.dirty_set WHERE target='b' AND logical_key=%s)",
                hot,
            )
        )
    q("SELECT redis_async.set_target_options('b','{\"batch_keys\":32}')")
    print(
        "PASS cold receipts and dirty keys progress during continuously superseded hot delivery",
        flush=True,
    )


def dirty_lock_order(connect, c, control, quiescent):
    assert quiescent(control("b", False)) == "quiescent"
    for key in ("lock_z", "lock_a"):
        c.execute("SELECT redis_async.mark_dirty('b','item',%s)", (key,))

    def acknowledge():
        with connect() as sender:
            sender.execute("SET application_name='review_dirty_ack'")
            sender.execute("""SELECT redis_async._result_batch(jsonb_build_object('t',target,'g',generation,
                'epoch',epoch,'units','[{"work":{"projector":"item","key":"lock_z","dirty_gen":1,"ids":[]}},
                {"work":{"projector":"item","key":"lock_a","dirty_gen":1,"ids":[]}}]'::jsonb))
                FROM redis_async.runtime WHERE target='b'""")

    with (
        connect(auto=False) as writer,
        concurrent.futures.ThreadPoolExecutor(1) as executor,
    ):
        writer.execute(
            "SELECT FROM redis_async.dirty_set WHERE target='b' AND logical_key='lock_a' FOR UPDATE"
        )
        task = executor.submit(acknowledge)
        try:
            eventually(
                lambda: c.execute(
                    "SELECT EXISTS(SELECT FROM pg_stat_activity WHERE application_name='review_dirty_ack' AND wait_event_type='Lock')"
                ).fetchone()[0]
            )
            writer.execute(
                "SELECT FROM redis_async.dirty_set WHERE target='b' AND logical_key='lock_z' FOR UPDATE NOWAIT"
            )
            writer.execute(
                "SELECT redis_async.mark_dirty_batch('b','item',ARRAY['lock_z','lock_a'])"
            )
        finally:
            writer.commit()
        task.result(timeout=5)
    assert (
        c.execute(
            "SELECT count(*) FROM redis_async.dirty_set WHERE target='b' AND logical_key IN ('lock_a','lock_z') AND dirty_gen=2"
        ).fetchone()[0]
        == 2
    )
    control("b", True)
    print(
        "PASS mixed batch ACKs lock dirty identities in writer order and retain concurrent generations",
        flush=True,
    )


def lifecycle(connect):
    with connect("postgres") as catalog:
        catalog.execute("CREATE DATABASE lifecycle_review")
    with (
        connect("lifecycle_review") as writer,
        connect("lifecycle_review", auto=False) as admin,
    ):
        writer.execute("CREATE EXTENSION pg_redis_async")
        for name in ("a", "b"):
            writer.execute("SELECT redis_async.configure_target(%s,%s)", (name, name))
        writer.execute(Path(__file__).with_name("consumer.sql").read_text())
        writer.execute("SELECT redis_async.request_worker_stop()")
        writer.execute("SELECT redis_async._quota_init()")
        for isolation in ("REPEATABLE READ", "SERIALIZABLE"):
            for work in ("enqueue", "mark_dirty"):
                for operation in (
                    "SELECT redis_async.retire_target('a','review')",
                    "DROP EXTENSION pg_redis_async CASCADE",
                    "DROP SCHEMA redis_async CASCADE",
                ):
                    admin.execute(f"SET TRANSACTION ISOLATION LEVEL {isolation}")
                    assert admin.execute(
                        "SELECT NOT EXISTS(TABLE redis_async.outbox_active) AND NOT EXISTS(TABLE redis_async.dirty_set)"
                    ).fetchone()[0]
                    writer.execute(f"SELECT redis_async.{work}('a','item','stale')")
                    try:
                        admin.execute(operation)
                    except psycopg.Error as exc:
                        assert "READ COMMITTED" in str(exc), (isolation, operation, exc)
                    else:
                        raise AssertionError((isolation, operation, work))
                    admin.rollback()
                    assert writer.execute(
                        "SELECT slot IS NOT NULL FROM redis_async.runtime WHERE target='a'"
                    ).fetchone()[0]
                    if work == "enqueue":
                        assert (
                            writer.execute(
                                "SELECT redis_async.retire_receipts(array_agg((target,seq)::redis_async.receipt),'review') FROM redis_async.outbox_active"
                            ).fetchone()[0]
                            == 1
                        )
                    else:
                        assert (
                            writer.execute(
                                "SELECT redis_async.retire_dirty('a','review')"
                            ).fetchone()[0]
                            == 1
                        )
        for work in ("enqueue", "mark_dirty"):
            for command in (
                "SELECT redis_async.retire_target('a','review')",
                "DROP EXTENSION pg_redis_async CASCADE",
                "DROP SCHEMA redis_async CASCADE",
            ):
                with (
                    connect("lifecycle_review", auto=False) as business,
                    concurrent.futures.ThreadPoolExecutor(1) as executor,
                ):

                    def administrative():
                        with connect("lifecycle_review") as conn:
                            conn.execute(
                                "SET application_name='review_waiting_lifecycle'"
                            )
                            try:
                                conn.execute(command)
                            except psycopg.Error as exc:
                                return str(exc)
                            return "succeeded"

                    business.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
                    business.execute(f"SELECT redis_async.{work}('a','item','racing')")
                    result = executor.submit(administrative)
                    try:
                        eventually(
                            lambda: writer.execute("""SELECT EXISTS(SELECT FROM pg_stat_activity
                           WHERE application_name='review_waiting_lifecycle' AND wait_event_type='Lock')""").fetchone()[
                                0
                            ]
                        )
                    finally:
                        business.commit()
                    assert "outstanding" in result.result(timeout=5)
                    if work == "enqueue":
                        writer.execute(
                            "SELECT redis_async.retire_receipts(array_agg((target,seq)::redis_async.receipt),'review') FROM redis_async.outbox_active"
                        )
                    else:
                        writer.execute("SELECT redis_async.retire_dirty('a','review')")
        admin.execute("SELECT redis_async.retire_target('a','closed')")
        with concurrent.futures.ThreadPoolExecutor(1) as executor:

            def fixed_writer():
                with connect("lifecycle_review", auto=False) as business:
                    business.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
                    business.execute("SET application_name='review_waiting_writer'")
                    business.execute("SELECT count(*) FROM redis_async.target")
                    try:
                        business.execute(
                            "SELECT redis_async.mark_dirty('a','item','late')"
                        )
                    except psycopg.Error as exc:
                        return exc.sqlstate
                    return "succeeded"

            result = executor.submit(fixed_writer)
            try:
                eventually(
                    lambda: writer.execute("""SELECT EXISTS(SELECT FROM pg_stat_activity WHERE
                    application_name='review_waiting_writer' AND wait_event_type='Lock')""").fetchone()[
                        0
                    ]
                )
            finally:
                admin.commit()
            assert result.result(timeout=5) in ("40001", "P0001")
        writer.execute("DROP EXTENSION pg_redis_async CASCADE")
    with connect("postgres") as catalog:
        catalog.execute("DROP DATABASE lifecycle_review")
    print(
        "PASS fixed-snapshot retirement and both uninstall paths preserve concurrent work",
        flush=True,
    )

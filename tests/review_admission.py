"""R22 transaction races in a private, unallowlisted database. Not test results."""

import concurrent.futures
from pathlib import Path

from boundaries import eventually


def speculative_eviction(c, connect):
    """Capacity changes after DELETE begins; fail-open must undo its deletions."""
    gate = 1970651282
    seeds = c.execute(
        "SELECT array_agg(x.seq) FROM unnest(redis_async.enqueue_batch('a','item',ARRAY['old_1','old_2','old_3','old_4']))x"
    ).fetchone()[0]
    c.execute(
        "SELECT redis_async._finish_at('a',%s::bigint[],'applied',NULL,clock_timestamp()-interval '2 minutes')",
        (seeds,),
    )
    c.execute(
        """SELECT redis_async.configure_limits('{"active_rows":16,"terminal_rows":4,"terminal_bytes":1024}','a')"""
    )
    c.execute(
        """SELECT redis_async.configure_limits('{"active_rows":1,"terminal_rows":100,"terminal_bytes":25600}')"""
    )
    c.execute(
        "SELECT redis_async.set_overflow_policy(NULL,'fail_open_resync','0 seconds')"
    )
    c.execute(
        "SELECT redis_async.set_overflow_policy('a','evict_oldest_applied','0 seconds')"
    )
    c.execute("CREATE SEQUENCE demo.r22_trim_attempts")
    c.execute(
        f"""CREATE FUNCTION demo.r22_trim_gate() RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog AS $$
        BEGIN
         IF OLD.target='a' THEN
          PERFORM nextval('demo.r22_trim_attempts');
          PERFORM pg_advisory_xact_lock({gate},0);
         END IF;
         RETURN OLD;
        END $$"""
    )
    c.execute(
        "CREATE TRIGGER r22_trim_gate BEFORE DELETE ON redis_async.receipt_terminal FOR EACH ROW EXECUTE FUNCTION demo.r22_trim_gate()"
    )
    c.execute("SELECT pg_advisory_lock(%s,0)", (gate,))
    writer_pid = []

    def admit():
        with connect(auto=False) as writer:
            writer_pid.append(writer.info.backend_pid)
            return writer.execute(
                "SELECT redis_async.enqueue('a','item','omitted_after_trim') IS NULL"
            ).fetchone()[0]

    with concurrent.futures.ThreadPoolExecutor(1) as pool:
        result = pool.submit(admit)
        try:
            eventually(
                lambda: writer_pid
                and c.execute(
                    "SELECT %s=ANY(pg_blocking_pids(%s))",
                    (c.info.backend_pid, writer_pid[0]),
                ).fetchone()[0]
            )
            # The first attempt saw target terminal pressure only. While its
            # DELETE is held, another transaction fills DB active capacity and
            # commits a larger target terminal bound. After the child abort,
            # only DB fail-open remains applicable.
            with connect(auto=False) as competing:
                competing.execute("SELECT redis_async.mark_dirty('b','item','held')")
                competing.execute(
                    """SELECT redis_async.configure_limits('{"terminal_rows":8,"terminal_bytes":2048}','a')"""
                )
        finally:
            c.execute("SELECT pg_advisory_unlock(%s,0)", (gate,))
        assert result.result(timeout=10)
    assert c.execute("SELECT is_called FROM demo.r22_trim_attempts").fetchone()[0]
    assert (
        c.execute(
            "SELECT count(*) FROM redis_async.receipt_terminal WHERE target='a'"
        ).fetchone()[0]
        == 4
    )
    assert (
        c.execute(
            "SELECT count(*) FROM redis_async.terminal_partition_deletes WHERE target='a'"
        ).fetchone()[0]
        == 0
    )
    usage = c.execute("SELECT redis_async._quota_usage('a')").fetchone()[0]
    assert usage["reserved_terminal_rows"] == usage["applied"] == 4
    assert usage["active_rows"] == usage["total_clean_deleted"] == 0
    assert c.execute(
        "SELECT EXISTS(SELECT FROM redis_async.resync_state WHERE target='a')"
    ).fetchone()[0]
    assert (
        c.execute(
            "SELECT count(*) FROM redis_async.outbox_active WHERE target='a'"
        ).fetchone()[0]
        == 0
    )
    assert (
        c.execute(
            "SELECT count(*) FROM redis_async.dirty_set WHERE target='b'"
        ).fetchone()[0]
        == 1
    )


def final_limits(c, connect):
    """The native helper covers the publication sequence, this covers SQL commit."""
    c.execute("SELECT redis_async.configure_limits('{\"active_rows\":100}','a')")
    with connect(auto=False) as administrator:
        administrator.execute(
            "SELECT redis_async.configure_limits('{\"active_rows\":500}','a')"
        )
        administrator.execute("SAVEPOINT discarded")
        administrator.execute(
            "SELECT redis_async.configure_limits('{\"active_rows\":450}','a')"
        )
        administrator.execute("ROLLBACK TO discarded")
        administrator.execute(
            "SELECT redis_async.configure_limits('{\"active_rows\":150}','a')"
        )
    with connect(auto=False) as borrower:
        assert (
            borrower.execute(
                "SELECT redis_async._quota_try_reserve('a',151,0,0)"
            ).fetchone()[0]
            == 1
        )
        assert (
            borrower.execute(
                "SELECT active_rows FROM redis_async._limits('a')"
            ).fetchone()[0]
            == 150
        )


def run(connect):
    database = "review_admission"
    with connect("postgres") as administrator:
        administrator.execute("CREATE DATABASE " + database)

    def isolated(auto=True):
        return connect(database, auto=auto)

    try:
        with isolated() as c:
            c.execute("CREATE EXTENSION pg_redis_async")
            for name in ("a", "b"):
                c.execute(
                    "SELECT redis_async.configure_target(%s,%s)",
                    (name, name + ".invalid"),
                )
            c.execute(Path(__file__).with_name("consumer.sql").read_text())
            speculative_eviction(c, isolated)
            final_limits(c, isolated)
    finally:
        with connect("postgres") as administrator:
            administrator.execute("DROP DATABASE " + database)

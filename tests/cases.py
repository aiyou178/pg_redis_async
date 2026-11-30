"""Additional release-contract scenarios on the same isolated service fixture."""

import concurrent.futures
import os
import signal
import subprocess
import time

import psycopg


def extra(
    c,
    connect,
    enqueue,
    wait,
    status,
    redis,
    relay,
    control,
    quiescent,
    put,
    q,
    configure_allow,
    pgctl,
    security_b,
):
    for k in ("script", "expired", "json"):
        put(k, "value")
        assert wait("a", enqueue(c, "a", k)) == "applied"
    assert redis(0, "GET", "demo:script") == "value" and not redis(
        0, "GET", "demo:expired"
    )
    assert (
        redis(0, "JSON.GET", "demo:json") == '{"v":"value"}'
        and 0 < int(redis(0, "PTTL", "demo:json")) <= 10000
    )
    c.execute("DELETE FROM demo.item WHERE k='script'")
    put("delete", "value")
    assert wait("a", enqueue(c, "a", "delete")) == "applied"
    c.execute("DELETE FROM demo.item WHERE k='delete'")
    assert wait("a", enqueue(c, "a", "delete")) == "applied" and not redis(
        0, "GET", "demo:delete"
    )
    n = enqueue(c, "a", "noop")
    assert wait("a", n) == "applied"
    assert (
        q("SELECT reason FROM redis_async.receipt_terminal WHERE seq=%s", n) == "noop"
    )
    print(
        "PASS named script, absolute/relative TTL, JSON root replacement, deletion and noop",
        flush=True,
    )
    # Pause with a previously connected but now unreachable endpoint cannot be acknowledged.
    relay.online = False
    t = control("b", False)
    assert quiescent(t, 400) == "timeout"
    relay.online = True
    assert quiescent(t) == "quiescent"
    relay.fault("late_install")
    control("b", True)
    assert relay.hit.wait(10)
    n = enqueue(c, "b", "one")
    assert wait("b", n) == "applied"
    epoch = q("SELECT epoch FROM redis_async.stats('b')")
    relay.release.set()
    assert (
        wait("b", enqueue(c, "b", "one")) == "applied"
        and int(redis(1, "GET", q("SELECT fence_key FROM redis_async.stats('b')")))
        == epoch
    )
    # Transaction-wide atomic fanout at capacity, with concurrent SKIP LOCKED reservations.
    t = control("b", False)
    assert quiescent(t) == "quiescent"
    c.execute("SELECT redis_async.configure_limits('{\"active_rows\":8}','b')")

    def admit(i):
        with connect(auto=False) as tx:
            try:
                enqueue(tx, "a", "bounded")
                enqueue(tx, "b", str(i))
                tx.commit()
                return True
            except psycopg.Error as e:
                assert e.sqlstate == "53000", e
                tx.rollback()
                return False

    with concurrent.futures.ThreadPoolExecutor(6) as pool:
        accepted = sum(pool.map(admit, range(24)))
    assert accepted == 8 and q("SELECT pending FROM redis_async.stats('b')") == 8
    assert (
        q(
            "SELECT redis_async.retire_receipts(array_agg((target,seq)::redis_async.receipt),'test_budget') FROM redis_async.outbox_active WHERE target='b'"
        )
        == 8
    )
    c.execute("SELECT redis_async.configure_limits('{\"active_rows\":65536}','b')")
    control("b", True)
    print(
        "PASS stale fence installation, unreachable pause barrier, concurrent target capacity",
        flush=True,
    )
    # A process is killed with an executed write awaiting PG acknowledgement.
    relay.fault("lost_reply")
    n = enqueue(c, "b", "one")
    assert relay.hit.wait(10)
    pid = q("SELECT worker_pid FROM redis_async.stats('b')")
    assert q("SELECT pg_terminate_backend(%s)", pid)
    relay.release.set()
    assert wait("b", n) == "applied"
    # Force real crash recovery in this private initdb cluster. Validate PID ownership before signaling.
    relay.fault("lost_reply")
    n = enqueue(c, "b", "one")
    assert relay.hit.wait(8)
    pid = q(
        "SELECT a.pid FROM pg_stat_activity a JOIN redis_async.stats('b') s ON a.pid=s.worker_pid WHERE a.backend_type='pg_redis_async sender' AND a.datname=current_database()"
    )
    relay.online = False
    os.kill(pid, signal.SIGKILL)
    relay.release.set()
    deadline = time.monotonic() + 15
    while True:
        assert time.monotonic() < deadline, "sender did not recover from SIGKILL"
        try:
            with connect() as restarted:
                newpid = restarted.execute(
                    "SELECT worker_pid FROM redis_async.stats('b')"
                ).fetchone()[0]
                if newpid and newpid != pid:
                    assert (
                        restarted.execute(
                            "SELECT status FROM redis_async.receipt_status(ARRAY[('b',%s)::redis_async.receipt])",
                            [n],
                        ).fetchone()[0]
                        == "pending"
                    )
                    break
        except psycopg.OperationalError:
            pass
        time.sleep(0.05)
    # A full active-cluster restart must also recover this same ticket without another business write.
    pgctl("restart")
    relay.online = True
    with connect() as fresh:

        def scalar(s, *v):
            return fresh.execute(s, v or None).fetchone()[0]

        assert (
            scalar(
                "SELECT (redis_async.wait_synced(ARRAY[('b',%s)::redis_async.receipt],15000)).outcome",
                n,
            )
            == "applied"
        )
        socket_dir = scalar("SHOW unix_socket_directories")
        port = scalar("SHOW port")
        fresh.execute("SELECT redis_async.set_retention('48 hours','9 days')")
        fresh.execute("CREATE DATABASE clone")
        dump = subprocess.check_output(
            [
                "pg_dump",
                "-h",
                socket_dir,
                "-p",
                port,
                "-U",
                "postgres",
                "-d",
                "queue",
                "-Fc",
            ]
        )
        subprocess.run(
            [
                "pg_restore",
                "-h",
                socket_dir,
                "-p",
                port,
                "-U",
                "postgres",
                "-d",
                "clone",
                "--exit-on-error",
            ],
            input=dump,
            check=True,
        )
        with connect("clone") as restored:
            assert restored.execute(
                "SELECT applied=interval '48 hours' AND retired=interval '216 hours' FROM redis_async.retention_policy"
            ).fetchone()[0]
            assert restored.execute(
                "SELECT min_pool_size=2 AND max_pool_size=3 FROM redis_async.target WHERE name='a'"
            ).fetchone()[0]
            assert restored.execute(
                "SELECT desired='paused' FROM redis_async.database_control"
            ).fetchone()[0]
            assert (
                restored.execute(
                    "SELECT count(*) FROM redis_async.outbox_active"
                ).fetchone()[0]
                == 0
            )
            assert (
                restored.execute(
                    "SELECT count(*) FROM redis_async.receipt_terminal"
                ).fetchone()[0]
                == 0
            )
            assert restored.execute(
                "SELECT bool_and(NOT enabled AND epoch=0) FROM redis_async.runtime"
            ).fetchone()[0]
        print(
            "PASS in-flight sender termination, SIGKILL crash recovery, idle restart and inert logical restore",
            flush=True,
        )
        from topology import topology

        topology(fresh, connect, redis, relay, pgctl, security_b)

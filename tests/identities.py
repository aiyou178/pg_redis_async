"""Never inherit a sender or revive a missing fence when identity changes."""

import socket
import threading
import time

from boundaries import eventually, expect_error


def identities(
    c, connect, enqueue, wait, status, redis, relay, control, quiescent, put, q
):
    c.execute("CREATE DATABASE fixture_template")
    with connect("fixture_template") as template:
        template.execute("CREATE EXTENSION pg_redis_async")
        template.execute(
            "SELECT redis_async.configure_target('sample','localhost',12345,0,'disabled')"
        )
        token = template.execute(
            "SELECT redis_async.set_enabled('sample',false)::text"
        ).fetchone()[0]
        key = template.execute(
            "SELECT fence_key FROM redis_async.stats('sample')"
        ).fetchone()[0]
    c.execute("ALTER DATABASE fixture_template IS_TEMPLATE true")
    c.execute("CREATE DATABASE fixture_copy TEMPLATE fixture_template")
    c.execute("ALTER SYSTEM SET pg_redis_async.databases='queue,fixture_template'")
    q("SELECT pg_reload_conf()")
    with connect("fixture_copy") as copy:
        assert (
            key
            != copy.execute(
                "SELECT fence_key FROM redis_async.stats('sample')"
            ).fetchone()[0]
        )
        expect_error(
            lambda: copy.execute("SELECT redis_async.wait_quiescent(%s,0)", [token])
        )
        time.sleep(0.6)
        assert (
            q(
                "SELECT count(*) FROM pg_stat_activity WHERE backend_type='pg_redis_async sender' AND datname IN ('fixture_copy','fixture_template')"
            )
            == 0
        )
    c.execute("ALTER SYSTEM SET pg_redis_async.databases='queue'")
    q("SELECT pg_reload_conf()")
    c.execute("DROP DATABASE fixture_copy")
    c.execute("ALTER DATABASE fixture_template IS_TEMPLATE false")
    c.execute("DROP DATABASE fixture_template")
    # A true TLS handshaking socket which never sends a server hello. Healthy target still completes.
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen()
        listener.settimeout(8)
        connected = threading.Event()
        release = threading.Event()

        def stall():
            with listener.accept()[0]:
                connected.set()
                release.wait(6)

        thread = threading.Thread(target=stall, daemon=True)
        thread.start()
        q(
            "SELECT redis_async.configure_target('stall','127.0.0.1',%s,0,'verify_full')",
            listener.getsockname()[1],
        )
        control("stall", True)
        assert connected.wait(5)
        n = enqueue(c, "a", "one")
        assert wait("a", n, 1200) == "applied"
        eventually(
            lambda: (
                q("SELECT error_code FROM redis_async.stats('stall')")
                == "connect_timeout"
            )
        )
        release.set()
        thread.join(2)
        assert quiescent(control("stall", False)) == "quiescent"
        q("SELECT redis_async.retire_target('stall','tls_unavailable')")
    # Redis executed the epoch install but its reply is withheld. No application writes from it.
    assert quiescent(control("b", False)) == "quiescent"
    relay.fault("lost_install")
    control("b", True)
    assert relay.hit.wait(8)
    n = enqueue(c, "b", "one")
    assert status("b", n) == "pending" and wait("b", n) == "applied"
    relay.release.set()

    # Redis loses its reserved key. Historical applied remains, new obligations cannot pass the fence.
    def create(name):
        q(
            "SELECT redis_async.configure_target(%s,'127.0.0.1',%s,6,'disabled',NULL,NULL,'b')",
            name,
            relay.port,
        )
        assert (
            redis(
                1,
                "SET",
                q("SELECT fence_key FROM redis_async.stats(%s)", name),
                "0" * 20,
                "NX",
                db=6,
            )
            == "OK"
        )
        q(
            "SELECT redis_async.configure_projector_policy('item',ARRAY['app','postgres']::regrole[],ARRAY['a','b',%s],ARRAY['demo:'])",
            name,
        )
        control(name, True)

    create("before")
    put("restore", "new source")
    old = enqueue(c, "before", "restore")
    assert wait("before", old) == "applied"
    assert quiescent(control("before", False)) == "quiescent"
    redis(
        1,
        "DEL",
        q("SELECT fence_key FROM redis_async.stats('before')"),
        "demo:restore",
        db=6,
    )
    control("before", True)
    pending = enqueue(c, "before", "restore")
    eventually(
        lambda: q("SELECT error_code FROM redis_async.stats('before')") == "fenced"
    )
    assert (
        status("before", old) == "applied"
        and status("before", pending) == "pending"
        and not redis(1, "GET", "demo:restore", db=6)
    )
    assert quiescent(control("before", False)) == "quiescent"
    q(
        "SELECT redis_async.retire_receipts(ARRAY[('before',%s)::redis_async.receipt],'target_lost')",
        pending,
    )
    q("SELECT redis_async.retire_target('before','target_lost')")
    create("after")
    assert (
        wait("after", enqueue(c, "after", "restore")) == "applied"
        and redis(1, "GET", "demo:restore", db=6) == "new source"
        and status("before", pending) == "retired"
    )
    q(
        "SELECT redis_async.configure_projector_policy('item',ARRAY['app','postgres']::regrole[],ARRAY['a','b'],ARRAY['demo:'])"
    )
    assert quiescent(control("after", False)) == "quiescent"
    q("SELECT redis_async.retire_target('after','test_complete')")
    print(
        "PASS template/control isolation, independent TLS timeout, lost installation reply, fail-closed key loss and explicit target replacement",
        flush=True,
    )

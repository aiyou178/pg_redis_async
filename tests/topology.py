"""Exercise database scheduling, physical standby promotion and final teardown locally."""

from destinations import add

import subprocess
from pathlib import Path

import psycopg
from boundaries import eventually


def topology(fresh, connect, redis, relay, pgctl, security_b):
    def scalar(s, *p):
        return fresh.execute(s, p or None).fetchone()[0]

    with connect("clone") as clone:

        def there(s, *p):
            return clone.execute(s, p or None).fetchone()[0]

        add(
            clone,
            "isolated",
            "127.0.0.1",
            security_b,
            port=relay.port,
            db=7,
            tls_mode="disabled",
        )
        assert (
            redis(
                1,
                "SET",
                there("SELECT fence_key FROM redis_async.stats('isolated')"),
                "0" * 20,
                "NX",
                db=7,
            )
            == "OK"
        )
        there(
            "SELECT redis_async.configure_projector_policy('item',ARRAY['postgres']::regrole[],ARRAY['isolated'],ARRAY['demo:'])"
        )
        there("SELECT redis_async.set_enabled('isolated',true)")
        there("SELECT redis_async.request_worker_start()")
        clone.execute("INSERT INTO demo.item VALUES('fair','other database')")
        n = there("SELECT (redis_async.enqueue('isolated','item','fair')).seq")
        assert (
            there(
                "SELECT (redis_async.wait_synced(ARRAY[('isolated',%s)::redis_async.receipt],0)).outcome",
                n,
            )
            == "timeout"
        )
        fresh.execute("ALTER SYSTEM SET pg_redis_async.max_workers=1")
        fresh.execute("ALTER SYSTEM SET pg_redis_async.databases='clone,queue'")
        scalar("SELECT pg_reload_conf()")
        assert (
            there(
                "SELECT (redis_async.wait_synced(ARRAY[('isolated',%s)::redis_async.receipt],20000)).outcome",
                n,
            )
            == "applied"
            and redis(1, "GET", "demo:fair", db=7) == "other database"
        )
        assert not redis(1, "GET", "demo:fair", db=3)
        n = scalar("SELECT (redis_async.enqueue('a','item','one')).seq")
        assert (
            scalar(
                "SELECT (redis_async.wait_synced(ARRAY[('a',%s)::redis_async.receipt],20000)).outcome",
                n,
            )
            == "applied"
        )
        stop = there("SELECT redis_async.request_worker_stop()::text")
        assert (
            there("SELECT (redis_async.wait_worker_stopped(%s,20000)).outcome", stop)
            == "stopped"
        )
        fresh.execute("ALTER SYSTEM SET pg_redis_async.databases='queue'")
        scalar("SELECT pg_reload_conf()")
    fresh.execute("DROP DATABASE clone")
    print(
        "PASS two databases share one sender slot without starving or crossing Redis DBs",
        flush=True,
    )
    sock = scalar("SHOW unix_socket_directories")
    root = Path(scalar("SHOW data_directory")).parent
    data = root / "standby"
    sock2 = root / "s2"
    sock2.mkdir()
    port = scalar("SHOW port")
    log = root / "standby.log"
    started = False
    try:
        subprocess.run(
            [
                "pg_basebackup",
                "-d",
                f"host={sock} port={port} user=postgres",
                "-D",
                str(data),
                "-X",
                "stream",
                "--checkpoint=fast",
                "-R",
            ],
            check=True,
        )
        subprocess.run(
            [
                "pg_ctl",
                "-D",
                data,
                "-l",
                log,
                "-o",
                f"-p 5433 -k {sock2}",
                "-w",
                "start",
            ],
            check=True,
            stdout=subprocess.DEVNULL,
        )
        started = True

        def replica():
            return psycopg.connect(
                dbname="queue",
                host=str(sock2),
                port=5433,
                user="postgres",
                autocommit=True,
                connect_timeout=3,
            )

        with replica() as r:
            assert r.execute("SELECT pg_is_in_recovery()").fetchone()[0]
            assert (
                r.execute(
                    "SELECT count(*) FROM pg_stat_activity WHERE backend_type = 'pg_redis_async sender'"
                ).fetchone()[0]
                == 0
            )
            relay.online = False
            fresh.execute("INSERT INTO demo.item VALUES('promotion','after fence')")
            n = scalar("SELECT (redis_async.enqueue('b','item','promotion')).seq")
            assert (
                scalar(
                    "SELECT (redis_async.wait_synced(ARRAY[('b',%s)::redis_async.receipt],80)).outcome",
                    n,
                )
                == "timeout"
            )
            lsn = scalar("SELECT pg_current_wal_flush_lsn()")
            eventually(
                lambda: r.execute(
                    "SELECT pg_last_wal_replay_lsn()>=%s::pg_lsn", [lsn]
                ).fetchone()[0]
            )
            assert not redis(1, "GET", "demo:promotion")
        # Hard fence for this disposable topology: the original postmaster and all of its backends have exited.
        pgctl("stop")
        assert not (root / "pg" / "postmaster.pid").exists()
        relay.online = True
        subprocess.run(
            ["pg_ctl", "-D", data, "-w", "promote"],
            check=True,
            stdout=subprocess.DEVNULL,
        )
        with replica() as new:
            assert (
                new.execute(
                    "SELECT (redis_async.wait_synced(ARRAY[('b',%s)::redis_async.receipt],15000)).outcome",
                    [n],
                ).fetchone()[0]
                == "applied"
                and redis(1, "GET", "demo:promotion") == "after fence"
            )
            stop = new.execute(
                "SELECT redis_async.request_worker_stop()::text"
            ).fetchone()[0]
            assert (
                new.execute(
                    "SELECT (redis_async.wait_worker_stopped(%s,8000)).outcome", [stop]
                ).fetchone()[0]
                == "stopped"
            )
            new.execute("ALTER SYSTEM SET pg_redis_async.databases=''")
            new.execute("SELECT pg_reload_conf()")
            eventually(
                lambda: new.execute(
                    "SELECT current_setting('pg_redis_async.databases')=''"
                ).fetchone()[0]
            )
            new.execute("DROP EXTENSION pg_redis_async")
        print(
            "PASS recovery stays inert, old primary stopped before promotion, idle backlog recovers, clean uninstall",
            flush=True,
        )
    except BaseException:
        if log.exists():
            print("\n".join(log.read_text().splitlines()[-15:]))
        raise
    finally:
        if started:
            subprocess.run(
                ["pg_ctl", "-D", data, "-m", "immediate", "-w", "stop"],
                check=False,
                stdout=subprocess.DEVNULL,
            )

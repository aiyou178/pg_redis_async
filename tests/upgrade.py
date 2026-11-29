"""Upgrade a disposable database after an actual offline library replacement."""

from pathlib import Path

from database import tap


def prepare(connect):
    with connect("postgres") as c:
        c.execute("CREATE DATABASE upgrade_fixture")
    with connect("upgrade_fixture") as c:
        c.execute("CREATE EXTENSION pg_redis_async VERSION '0.0.1'")
        for target in ("a", "b"):
            c.execute(
                "SELECT redis_async.configure_target(%s,%s)",
                (target, target + ".invalid"),
            )
        c.execute(Path(__file__).with_name("consumer.sql").read_text())
        c.execute(
            "SELECT redis_async.retire_receipts(ARRAY[redis_async.enqueue('a','item','upgrade_retired')],'upgrade_fixture')"
        )
        c.execute("SELECT redis_async.configure_limits('{\"active_rows\":32}','a')")
        c.execute("SELECT redis_async.enqueue('a','item','upgrade_pending')")
        c.execute("SELECT redis_async.enqueue('a','item','upgrade_dead')")
        c.execute(
            "UPDATE redis_async.outbox_active SET state='dead' WHERE logical_key='upgrade_dead'"
        )
        c.execute("SELECT redis_async.request_worker_stop()")
        # Allowlist is empty and no worker/socket has ever started in this DB.


def verify(pg, socket, connect, pgtap_sql):
    with connect("upgrade_fixture") as c:
        c.execute("ALTER EXTENSION pg_redis_async UPDATE TO '0.2.0'")
        c.execute("SELECT redis_async._quota_init()")
        if pgtap_sql:
            c.execute(pgtap_sql.read_text())
        else:
            c.execute("CREATE EXTENSION pgtap")
    tap(pg, socket, "upgrade_fixture", [Path(__file__).with_name("upgrade.sql")])
    with connect("postgres") as c:
        c.execute("DROP DATABASE upgrade_fixture")
    print("PASS offline 0.0.1 binary to 0.2.0 binary and SQL upgrade", flush=True)

"""Upgrade a disposable database after an actual offline library replacement."""

from pathlib import Path
import subprocess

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
        c.execute(
            "SELECT redis_async._finish('a',ARRAY[(redis_async.enqueue('a','item','upgrade_applied')).seq],'applied','upgrade_fixture')"
        )
        c.execute("SELECT redis_async.enqueue('a','item','upgrade_pending')")
        c.execute("SELECT redis_async.enqueue('a','item','upgrade_dead')")
        c.execute(
            "UPDATE redis_async.outbox_active SET state='dead' WHERE logical_key='upgrade_dead'"
        )
        c.execute("SELECT redis_async.request_worker_stop()")
        # Allowlist is empty and no worker/socket has ever started in this DB.


def verify(pg, socket, connect, pgtap_sql):
    with connect("upgrade_fixture") as c:
        # Existing projectors must be explicitly repaired before the schema
        # upgrade; an unpinned one cannot silently turn a healthy backlog dead.
        c.execute("ALTER FUNCTION demo.item_v1(text,jsonb) RESET search_path")
        try:
            c.execute("ALTER EXTENSION pg_redis_async UPDATE TO '0.0.2'")
        except Exception as error:
            assert "pinned search_path" in str(error)
        else:
            raise AssertionError("upgrade accepted an unpinned registered projector")
        c.execute("ALTER FUNCTION demo.item_v1(text,jsonb) SET search_path=pg_catalog")
        c.execute("ALTER EXTENSION pg_redis_async UPDATE TO '0.0.2'")
        c.execute("SELECT redis_async._quota_init()")
        if pgtap_sql:
            c.execute(pgtap_sql.read_text())
        else:
            c.execute("CREATE EXTENSION pgtap")
    tap(pg, socket, "upgrade_fixture", [Path(__file__).with_name("upgrade.sql")])
    # Runtime circuit/partition accounting must never leak into a logical clone.
    with connect("upgrade_fixture") as c:
        c.execute("INSERT INTO redis_async.resync_state(target) VALUES('a')")
        # pgTAP rolls its mutations back; persist explicit config separately
        # before testing that the direct upgrade's dump set carries it.
        c.execute("SELECT redis_async.set_target_pool('a',2,4)")
        c.execute("SELECT redis_async.set_retention('2 days','8 days')")
        upgraded_config = c.execute(
            "SELECT array_agg(c::regclass::text ORDER BY c::regclass::text) FROM pg_extension,unnest(extconfig)c WHERE extname='pg_redis_async'"
        ).fetchone()[0]
    with connect("postgres") as c:
        c.execute("CREATE DATABASE upgrade_restore")
    dump = subprocess.check_output(
        [
            str(pg / "pg_dump"),
            "-h",
            str(socket),
            "-U",
            "postgres",
            "-Fc",
            "upgrade_fixture",
        ]
    )
    subprocess.run(
        [
            str(pg / "pg_restore"),
            "-h",
            str(socket),
            "-U",
            "postgres",
            "--exit-on-error",
            "-d",
            "upgrade_restore",
        ],
        input=dump,
        check=True,
    )
    with connect("upgrade_restore") as c:
        c.execute("SELECT redis_async._quota_init()")
        assert (
            c.execute(
                "SELECT count(*) FROM redis_async.terminal_partition_counts"
            ).fetchone()[0]
            == 0
        )
        for ledger in ("terminal_partition_inserts", "terminal_partition_deletes"):
            assert (
                c.execute("SELECT count(*) FROM redis_async." + ledger).fetchone()[0]
                == 0
            )
        assert (
            c.execute("SELECT count(*) FROM redis_async.resync_state").fetchone()[0]
            == 0
        )
        assert (
            c.execute(
                "SELECT (redis_async._quota_usage('')->>'applied')::bigint+(redis_async._quota_usage('')->>'retired')::bigint"
            ).fetchone()[0]
            == 0
        )
        assert c.execute(
            "SELECT desired='paused' FROM redis_async.database_control"
        ).fetchone()[0]
        assert c.execute(
            "SELECT applied=interval '48 hours' AND retired=interval '192 hours' FROM redis_async.retention_policy"
        ).fetchone()[0]
        assert c.execute(
            "SELECT min_pool_size=2 AND max_pool_size=4 FROM redis_async.target WHERE name='a'"
        ).fetchone()[0]
        assert (
            c.execute(
                "SELECT array_agg(c::regclass::text ORDER BY c::regclass::text) FROM pg_extension,unnest(extconfig)c WHERE extname='pg_redis_async'"
            ).fetchone()[0]
            == upgraded_config
        )
    with connect("postgres") as c:
        c.execute("DROP DATABASE upgrade_restore")
        c.execute("DROP DATABASE upgrade_fixture")
    print("PASS offline 0.0.1 binary to 0.0.2 binary and SQL upgrade", flush=True)

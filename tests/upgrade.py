"""Direct upgrade with released ABI 2, plus recovery of both logical dump formats."""

from pathlib import Path
import secrets
import subprocess

import psycopg
from database import tap
from destinations import rotate
from psycopg import sql


def dump(pg, socket, db):
    return subprocess.check_output(
        [pg / "pg_dump", "-h", socket, "-U", "postgres", "-Fc", db]
    )


def restore(pg, socket, db, archive):
    subprocess.run(
        [
            pg / "pg_restore",
            "-h",
            socket,
            "-U",
            "postgres",
            "--exit-on-error",
            "-d",
            db,
        ],
        input=archive,
        check=True,
    )


def prepare(connect, pg, socket, peer):
    with connect("postgres") as admin:
        admin.execute("CREATE DATABASE upgrade_fixture")
        admin.execute("CREATE DATABASE legacy_restore")
    with connect("upgrade_fixture") as c:
        c.execute("CREATE EXTENSION pg_redis_async VERSION '0.0.2'")
        c.execute(
            "SELECT redis_async.configure_target('a','protected.invalid',credentials_ref=>'old_ref')"
        )
        c.execute(
            "SELECT redis_async.configure_target('ca_only','private.invalid',ca_ref=>'old_ca')"
        )
        c.execute(
            "SELECT redis_async.configure_target('b','127.0.0.1',%s,0,'disabled')",
            (peer.port if peer else 6379,),
        )
        c.execute(Path(__file__).with_name("consumer.sql").read_text())
        c.execute("SELECT redis_async.set_target_pool('a',2,4)")
        c.execute("SELECT redis_async.configure_limits('{\"active_rows\":32}','a')")
        c.execute("SELECT redis_async.grant_receipt_reader('fixture_monitor')")
        c.execute("SELECT redis_async.set_retention('48 hours','8 days')")
        c.execute(
            "SELECT redis_async.retire_receipts(ARRAY[redis_async.enqueue('a','item','ret')],'fixture')"
        )
        c.execute(
            "SELECT redis_async._finish('a',ARRAY[(redis_async.enqueue('a','item','ack')).seq],'applied','fixture')"
        )
        c.execute(
            "SELECT redis_async.enqueue('a','item','dead'); SELECT redis_async.enqueue('a','item','retry')"
        )
        c.execute(
            "UPDATE redis_async.outbox_active SET state=logical_key WHERE logical_key IN ('dead','retry')"
        )
        c.execute("SELECT redis_async.mark_dirty('a','item','dirty')")
        c.execute("INSERT INTO demo.item VALUES('upgrade','before swap')")
        if peer:
            warm = c.execute(
                "SELECT (redis_async.enqueue('b','item','upgrade')).seq"
            ).fetchone()[0]
            deliver(c, peer, "upgrade_fixture", warm, "before swap")
        receipt = c.execute(
            "SELECT (redis_async.enqueue('b','item','upgrade')).seq"
        ).fetchone()[0]
        if not peer:
            c.execute("SELECT redis_async.request_worker_stop()")
        instance = c.execute(
            "SELECT instance,fence_started FROM redis_async.database_control"
        ).fetchone()
        tickets = c.execute(
            "SELECT target,seq,state FROM redis_async.outbox_active ORDER BY seq"
        ).fetchall()
        fences = c.execute(
            "SELECT target,slot,epoch,writer_epoch,sealed_epoch FROM redis_async.runtime ORDER BY target"
        ).fetchall()
    restore(pg, socket, "legacy_restore", dump(pg, socket, "upgrade_fixture"))
    with connect("upgrade_fixture") as c:
        c.execute(
            "CREATE VIEW demo.legacy_dependency AS SELECT cred FROM redis_async.target"
        )
    return instance, tickets, receipt, fences


def allow(c, database):
    c.execute(
        sql.SQL("ALTER SYSTEM SET pg_redis_async.databases={}").format(
            sql.Literal(database)
        )
    )
    c.execute("SELECT pg_reload_conf()")


def deliver(c, peer, db, ticket, expected, *, existing_fence=False):
    """Inspect real Redis separately from the sender's relay, which counts AUTH frames."""
    from review_followup import RedisWire
    from boundaries import eventually

    admin = RedisWire(peer.upstream)
    try:
        fence = c.execute("SELECT fence_key FROM redis_async.stats('b')").fetchone()[0]
        if existing_fence:
            assert int(admin.command("GET", fence)) > 0
        else:
            assert admin.command("SET", fence, "0" * 20, "NX") == b"OK"
        allow(c, db)
        c.execute(
            "SELECT redis_async.set_enabled('b',true); SELECT redis_async.request_worker_start()"
        )
        assert (
            c.execute(
                "SELECT (redis_async.wait_synced(ARRAY[('b',%s)::redis_async.receipt],12000)).outcome",
                (ticket,),
            ).fetchone()[0]
            == "applied"
        )
        assert admin.command("GET", "demo:upgrade") == expected.encode()
        assert peer.counts["AUTH"] == 0 and peer.counts["EVALSHA"] > 0
        token = c.execute("SELECT redis_async.request_worker_stop()::text").fetchone()[
            0
        ]
        assert (
            c.execute(
                "SELECT (redis_async.wait_worker_stopped(%s::redis_async.control_token,5000)).outcome",
                (token,),
            ).fetchone()[0]
            == "stopped"
        )
        allow(c, "")
        eventually(
            lambda: c.execute(
                "SELECT current_setting('pg_redis_async.databases')='' "
            ).fetchone()[0]
        )
    finally:
        admin.close()


def verify(pg, socket, connect, pgtap_sql, previous, peer):
    instance, tickets, receipt, fences = previous
    with connect("upgrade_fixture") as c:
        try:
            c.execute("ALTER EXTENSION pg_redis_async UPDATE TO '0.0.3'")
        except psycopg.errors.DependentObjectsStillExist:
            pass
        else:
            raise AssertionError("external dependency was silently removed")
        assert (
            c.execute("SELECT schema_abi FROM redis_async.database_control").fetchone()[
                0
            ]
            == 2
        )
        assert c.execute(
            "SELECT to_regclass('redis_async.destination_security') IS NULL"
        ).fetchone()[0]
        c.execute("DROP VIEW demo.legacy_dependency")
        c.execute("ALTER FUNCTION demo.item_v1(text,jsonb) RESET search_path")
        try:
            c.execute("ALTER EXTENSION pg_redis_async UPDATE TO '0.0.3'")
        except psycopg.errors.RaiseException as error:
            assert "pinned search_path" in error.diag.message_primary
        else:
            raise AssertionError("upgrade accepted unpinned projection")
        c.execute("ALTER FUNCTION demo.item_v1(text,jsonb) SET search_path=pg_catalog")
        c.execute("ALTER EXTENSION pg_redis_async UPDATE TO '0.0.3'")
        assert (
            c.execute(
                "SELECT instance,fence_started FROM redis_async.database_control"
            ).fetchone()
            == instance
        )
        assert (
            c.execute(
                "SELECT target,seq,state FROM redis_async.outbox_active ORDER BY seq"
            ).fetchall()
            == tickets
        )
        assert (
            c.execute(
                "SELECT target,slot,epoch,writer_epoch,sealed_epoch FROM redis_async.runtime ORDER BY target"
            ).fetchall()
            == fences
        )
        c.execute("SELECT redis_async._quota_init()")
        c.execute(pgtap_sql.read_text() if pgtap_sql else "CREATE EXTENSION pgtap")
    tap(pg, socket, "upgrade_fixture", [Path(__file__).with_name("upgrade.sql")])
    with connect("legacy_restore") as c:
        c.execute("ALTER EXTENSION pg_redis_async UPDATE TO '0.0.3'")
        assert c.execute(
            "SELECT array_agg(target ORDER BY target) FROM redis_async.destination_security"
        ).fetchone()[0] == ["b"]
    marker = secrets.token_hex(24)
    with connect("upgrade_fixture") as c:
        if peer:
            deliver(
                c, peer, "upgrade_fixture", receipt, "before swap", existing_fence=True
            )
        rotate(
            c, "a", {"auth": "acl", "username": "writer-" + marker, "password": marker}
        )
        c.execute("INSERT INTO redis_async.resync_state(target) VALUES('a')")
        # Password-only is also dumpable as a requirement, never as material.
        from destinations import add

        add(c, "pass_only", "other.invalid", {"auth": "password", "password": marker})
        assert marker not in str(
            c.execute(
                "SELECT redis_async._settings(),array_agg(limits) FROM redis_async.stats()"
            ).fetchone()
        )
    archive = dump(pg, socket, "upgrade_fixture")
    plain = subprocess.check_output([pg / "pg_restore", "--file=-"], input=archive)
    assert marker.encode() not in plain
    with connect("postgres") as c:
        c.execute("CREATE DATABASE upgrade_restore")
    restore(pg, socket, "upgrade_restore", archive)
    with connect("upgrade_restore") as c:
        assert c.execute(
            "SELECT instance<>%s AND desired='paused' FROM redis_async.database_control",
            (instance[0],),
        ).fetchone()[0]
        assert c.execute(
            "SELECT bool_and(NOT enabled AND epoch=0) FROM redis_async.runtime"
        ).fetchone()[0]
        assert c.execute(
            "SELECT array_agg(target ORDER BY target) FROM redis_async.destination_security"
        ).fetchone()[0] == ["b"]
        assert c.execute(
            "SELECT auth_mode='none' AND requires_tls_material FROM redis_async.target WHERE name='ca_only'"
        ).fetchone()[0]
        for target in ("a", "ca_only", "pass_only"):
            try:
                c.execute("SELECT redis_async.set_enabled(%s,true)", (target,))
            except psycopg.errors.ObjectNotInPrerequisiteState as error:
                assert error.diag.message_primary == "credentials"
            else:
                raise AssertionError(f"unprovisioned {target} was enabled")
        assert not c.execute(
            "SELECT EXISTS(SELECT FROM redis_async.resync_state UNION ALL SELECT FROM redis_async.outbox_active UNION ALL SELECT FROM redis_async.receipt_terminal)"
        ).fetchone()[0]
        if peer:
            c.execute("UPDATE demo.item SET v='restored refill' WHERE k='upgrade'")
            ticket = c.execute(
                "SELECT (redis_async.enqueue('b','item','upgrade')).seq"
            ).fetchone()[0]
            deliver(c, peer, "upgrade_restore", ticket, "restored refill")
    with connect("postgres") as c:
        for db in ("legacy_restore", "upgrade_restore", "upgrade_fixture"):
            c.execute(sql.SQL("DROP DATABASE {}").format(sql.Identifier(db)))
    print(
        "PASS offline ABI 2 upgrade, dependency rollback, old and new logical archives"
        + (", and real no-AUTH delivery after upgrade and restore" if peer else ""),
        flush=True,
    )

"""Real-service regressions for the architecture review; never a result record."""

import concurrent.futures
import threading
import time

from boundaries import eventually


def review(c, connect, q, enqueue, wait, redis, relay, configure_allow):
    # R02: all 64 reservations must succeed before any writer commits. A row-lock
    # escrow cannot pass this barrier even with an almost empty queue.
    rendezvous = threading.Barrier(65, timeout=20)

    def writer(index):
        try:
            with connect(auto=False) as tx:
                ticket = enqueue(tx, "a", f"review_concurrency_{index}")
                rendezvous.wait()
                time.sleep(0.3)
                if index % 3:
                    tx.commit()
                    return ticket
                tx.rollback()
                return None
        except BaseException:
            rendezvous.abort()
            raise

    with concurrent.futures.ThreadPoolExecutor(64) as executor:
        futures = [executor.submit(writer, i) for i in range(64)]
        rendezvous.wait()
        # R04: while writers hold transactions, an earlier backlog can ACK.
        prior = enqueue(c, "a", "one")
        assert wait("a", prior, 2000) == "applied"
        tickets = [f.result(timeout=15) for f in futures]
    assert all(wait("a", t) == "applied" for t in tickets if t)
    assert (
        q(
            "SELECT count(*) FROM redis_async.outbox_active WHERE logical_key LIKE 'review_concurrency_%'"
        )
        == 0
    )

    # R05: a malformed sibling must not wipe a valid allowlist entry.
    configure_allow("queue," + "x" * 64)
    assert wait("a", enqueue(c, "a", "one")) == "applied"
    configure_allow("queue")

    # R06: both native and Lua-wrapped infrastructure errors are target failures.
    for message in (
        b"OOM command not allowed when used memory > maxmemory",
        b"READONLY You can't write against a read only replica",
        b"NOPERM this user has no permissions to access one of the keys",
        b"ERR Error running script: OOM command not allowed",
        b"ERR Error running script: READONLY You can't write",
        b"ERR Error running script: NOPERM key access denied",
        b"ERR max number of clients reached",
        b"CROSSSLOT Keys in request don't hash to the same slot",
    ):
        relay.inject(message, repeat=True)
        ticket = enqueue(c, "b", "one")
        assert relay.hit.wait(10)
        eventually(
            lambda: q(
                "SELECT state='retry' AND total_attempts>0 FROM redis_async.outbox_active WHERE seq=%s",
                ticket,
            )
        )
        try:
            assert (
                q(
                    "SELECT event_attempts FROM redis_async.outbox_active WHERE seq=%s",
                    ticket,
                )
                == 0
            )
        finally:
            relay.error = None
        assert wait("b", ticket) == "applied"

    # R07: use hostname resolution + delayed replies. The independent I/O runtime
    # must refill while the PG main thread is idle. The target is localhost.
    relay.delay = 0.01  # 10ms each direction, 20ms application RTT.
    c.execute("SELECT redis_async.set_target_pool('b',4,4)")
    eventually(
        lambda: q(
            "SELECT (limits#>>'{metrics,pool_connections_idle}')::int>=4 FROM redis_async.stats('b')"
        ),
        seconds=20,
    )
    before = relay.counts.copy()
    assert wait("b", enqueue(c, "b", "one")) == "applied"
    assert relay.counts["EVAL"] == before["EVAL"]
    assert relay.counts["COMMAND"] == before["COMMAND"]
    relay.delay = 0
    c.execute("SELECT redis_async.set_target_pool('b',2,2)")

    # Coalescing during an outage is cardinality-bounded and recovers without a
    # new write. Concurrent updates after a take must not be lost.
    relay.online = False
    for _ in range(10):
        c.execute("SELECT redis_async.mark_dirty_batch('b','item',ARRAY['one','hot2'])")
    assert q("SELECT count(*) FROM redis_async.dirty_set WHERE target='b'") == 2
    relay.online = True
    eventually(
        lambda: q("SELECT count(*) FROM redis_async.dirty_set WHERE target='b'") == 0
    )
    assert redis(1, "GET", "demo:one") == redis(0, "GET", "demo:one")

    # R04: an ACK SQL abort after a successful Redis reply must back off and
    # retry. The trigger is test-owned and removed before waiting for recovery.
    c.execute("""CREATE FUNCTION demo.abort_review_ack() RETURNS trigger LANGUAGE plpgsql AS $$
      BEGIN IF NEW.total_batches>OLD.total_batches THEN RAISE EXCEPTION 'review injected ACK abort';END IF;RETURN NEW;END$$;
      CREATE TRIGGER review_ack_abort BEFORE UPDATE ON redis_async.runtime FOR EACH ROW EXECUTE FUNCTION demo.abort_review_ack();""")
    before = relay.counts["EVALSHA"]
    ticket = enqueue(c, "b", "one")
    eventually(lambda: relay.counts["EVALSHA"] > before)
    time.sleep(0.3)
    assert relay.counts["EVALSHA"] - before < 10
    c.execute(
        "DROP TRIGGER review_ack_abort ON redis_async.runtime; DROP FUNCTION demo.abort_review_ack()"
    )
    assert wait("b", ticket) == "applied"
    print(
        "PASS architecture review concurrency, error isolation, hostname refill and dirty recovery",
        flush=True,
    )


def sql_faults_and_projection(c, connect, q, enqueue, wait, redis, control, quiescent):
    # R03: control/retirement, finish/clean and independent replay share no
    # long-lived budget rows. Run independent backend transactions repeatedly.
    def mutate(kind):
        with connect() as db:
            for _ in range(20):
                if kind == "clean":
                    db.execute("SELECT redis_async._clean()")
                elif kind == "limits":
                    db.execute(
                        "SELECT redis_async.configure_limits('{\"active_rows\":65536}','a')"
                    )
                else:
                    db.execute("SELECT redis_async.replay_dead_letter(%s,10)", (kind,))

    with concurrent.futures.ThreadPoolExecutor(4) as executor:
        list(executor.map(mutate, ("a", "b", "clean", "limits")))

    c.execute("GRANT INSERT ON demo.item TO redis_async_sender")
    # R09: READ ONLY is enforced even through a volatile helper called by a
    # STABLE projector. Distinct failures must remain diagnosable.
    c.execute("""CREATE FUNCTION demo.review_write() RETURNS void LANGUAGE sql VOLATILE SET search_path=pg_catalog AS $$INSERT INTO demo.item VALUES('illegal_review_write','bad')$$;
      CREATE FUNCTION demo.review_ro(text,jsonb) RETURNS jsonb LANGUAGE plpgsql STABLE SET search_path=pg_catalog AS $$BEGIN PERFORM demo.review_write();RETURN '{"operations":[],"noop":true}'::jsonb;END$$;
      CREATE FUNCTION demo.review_null(text,jsonb) RETURNS jsonb LANGUAGE sql STABLE SET search_path=pg_catalog AS $$SELECT NULL::jsonb$$;
      CREATE FUNCTION demo.review_large(text,jsonb) RETURNS jsonb LANGUAGE sql STABLE SET search_path=pg_catalog AS $$SELECT jsonb_build_object('payload',repeat('x',270000))$$;
      CREATE FUNCTION demo.review_denied(text,jsonb) RETURNS jsonb LANGUAGE sql STABLE SET search_path=pg_catalog AS $$SELECT '{"operations":[],"noop":true}'::jsonb$$;
      REVOKE EXECUTE ON FUNCTION demo.review_denied(text,jsonb) FROM PUBLIC;""")
    for name, expected in (
        ("ro", "projector_sql_error"),
        ("null", "projector_null_output"),
        ("large", "projector_output_too_large"),
        ("denied", "projector_permission_denied"),
    ):
        c.execute(
            "SELECT redis_async.register_projector(%s,'v1',%s::regprocedure)",
            ("review_" + name, f"demo.review_{name}(text,jsonb)"),
        )
        c.execute(
            "SELECT redis_async.configure_projector_policy(%s,ARRAY['postgres']::regrole[],ARRAY['a'],ARRAY['demo:'])",
            ("review_" + name,),
        )
        c.execute("SELECT redis_async.activate_projector(%s,'v1')", ("review_" + name,))
        ticket = q(
            "SELECT (redis_async.enqueue('a',%s,'review')).seq", "review_" + name
        )
        eventually(
            lambda: q(
                "SELECT reason FROM redis_async.outbox_active WHERE seq=%s", ticket
            )
            == expected
        )
        assert quiescent(control("a", False)) == "quiescent"
        c.execute(
            "SELECT redis_async.retire_receipts(ARRAY[('a',%s)::redis_async.receipt],'review_fixture')",
            (ticket,),
        )
        control("a", True)
    assert q("SELECT count(*) FROM demo.item WHERE k='illegal_review_write'") == 0
    c.execute("REVOKE INSERT ON demo.item FROM redis_async_sender")
    assert (
        wait("a", enqueue(c, "a", "one")) == "applied"
    )  # timeout/RO settings did not leak.


def managed_cache(c, q, enqueue, wait, redis, control, quiescent, creds):
    # R10 uses a real mounted symlink and password-only AUTH. Restore the fixture
    # in finally even if the new handshake fails, so teardown remains reliable.
    import json

    original = creds.read_bytes()
    secret = creds.with_name("review-secret.json")
    try:
        document = json.loads(original)
        old_digest = q("SELECT secret_digest FROM redis_async.runtime WHERE target='b'")
        old_aborts = q(
            "SELECT (redis_async.database_stats()#>>'{worker_clock,total_spi_aborts}')::bigint"
        )
        c.execute("""CREATE FUNCTION demo.abort_review_secret() RETURNS trigger LANGUAGE plpgsql AS $$BEGIN IF NEW.target='b' AND NEW.secret_digest IS DISTINCT FROM OLD.secret_digest THEN RAISE EXCEPTION 'review injected secret abort';END IF;RETURN NEW;END$$;
          CREATE TRIGGER review_secret_abort BEFORE UPDATE ON redis_async.runtime FOR EACH ROW EXECUTE FUNCTION demo.abort_review_secret();""")
        document["credentials"]["b"].pop("username")
        secret.write_text(json.dumps(document))
        secret.chmod(0o400)
        creds.unlink()
        creds.symlink_to(secret.name)
        c.execute("SELECT redis_async.reload_credentials()")
        eventually(
            lambda: q(
                "SELECT (redis_async.database_stats()#>>'{worker_clock,total_spi_aborts}')::bigint"
            )
            > old_aborts
        )
        assert (
            q("SELECT secret_digest FROM redis_async.runtime WHERE target='b'")
            == old_digest
        )
        c.execute(
            "DROP TRIGGER review_secret_abort ON redis_async.runtime;DROP FUNCTION demo.abort_review_secret()"
        )
        assert wait("b", enqueue(c, "b", "one")) == "applied"
    finally:
        c.execute(
            "DROP TRIGGER IF EXISTS review_secret_abort ON redis_async.runtime;DROP FUNCTION IF EXISTS demo.abort_review_secret()"
        )
        if creds.is_symlink():
            creds.unlink()
        creds.write_bytes(original)
        creds.chmod(0o600)
        secret.unlink(missing_ok=True)
        c.execute("SELECT redis_async.reload_credentials()")
        # Reload observes the file asynchronously and may supersede a control
        # token while committing its digest/generation. Finish restoration
        # before issuing the next pause whose generation this case will await.
        eventually(
            lambda: q("SELECT secret_digest FROM redis_async.runtime WHERE target='b'")
            == old_digest
        )
        assert wait("b", enqueue(c, "b", "one")) == "applied"

    assert quiescent(control("b", False)) == "quiescent"
    c.execute(
        "SELECT redis_async.set_target_options('b','{\"eviction_check\":\"best_effort\"}')"
    )
    redis(1, "ACL", "SETUSER", "default", "-config")
    try:
        control("b", True)
        assert wait("b", enqueue(c, "b", "one")) == "applied"
    finally:
        redis(1, "ACL", "SETUSER", "default", "+config")

    # Explicit cache mode survives a full fence loss. The warning/metric and
    # rebuild obligation remain visible; this does not assert strict fencing.
    assert quiescent(control("b", False)) == "quiescent"
    fence = q("SELECT fence_key FROM redis_async.stats('b')")
    redis(1, "DEL", fence)
    redis(1, "CONFIG", "SET", "maxmemory-policy", "allkeys-lru")
    c.execute(
        'SELECT redis_async.set_target_options(\'b\',\'{"eviction_check":"disabled","fence_mode":"auto_bootstrap_cache"}\')'
    )
    control("b", True)
    assert wait("b", enqueue(c, "b", "one")) == "applied"
    eventually(
        lambda: q(
            "SELECT coalesce((limits#>>'{metrics,cache_cold_events}')::int,0) FROM redis_async.stats('b')"
        )
        >= 1
    )
    assert q("SELECT (limits->>'resync_required')::bool FROM redis_async.stats('b')")
    assert quiescent(control("b", False)) == "quiescent"
    c.execute("SELECT redis_async.acknowledge_resync('b')")
    control("b", True)
    assert wait("b", enqueue(c, "b", "one")) == "applied"
    assert not q(
        "SELECT (limits->>'resync_required')::bool FROM redis_async.stats('b')"
    )
    assert quiescent(control("b", False)) == "quiescent"
    redis(1, "CONFIG", "SET", "maxmemory-policy", "noeviction")
    redis(1, "SET", fence, "0" * 20)
    c.execute(
        'SELECT redis_async.set_target_options(\'b\',\'{"eviction_check":"strict","fence_mode":"strict_persistent"}\')'
    )
    control("b", True)
    assert wait("b", enqueue(c, "b", "one")) == "applied"


def many_databases(c, connect, redis, relay):
    """R11: six databases, two senders, idle siblings then three busy DBs."""
    from pathlib import Path
    from psycopg import sql

    names = [f"review_db_{i}" for i in range(6)]
    allowlist = ",".join(["queue", *names])
    try:
        for index, name in enumerate(names):
            c.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
            with connect(name) as db:
                db.execute("CREATE EXTENSION pg_redis_async")
                db.execute(
                    "SELECT redis_async.configure_target('a','localhost',%s,%s,'disabled',NULL,NULL,'b')",
                    (relay.port, 8 + index),
                )
                db.execute(
                    "SELECT redis_async.configure_target('b',%s,6379,0,'disabled')",
                    (name + ".invalid",),
                )
                db.execute(Path(__file__).with_name("consumer.sql").read_text())
                fence = db.execute(
                    "SELECT fence_key FROM redis_async.stats('a')"
                ).fetchone()[0]
                redis(1, "SET", fence, "0" * 20, db=8 + index)
                db.execute(
                    "SELECT redis_async.set_enabled('a',true); SELECT redis_async.request_worker_start()"
                )
        c.execute("ALTER SYSTEM SET pg_redis_async.max_workers=2")
        c.execute(
            sql.SQL("ALTER SYSTEM SET pg_redis_async.databases={}").format(
                sql.Literal(allowlist)
            )
        )
        c.execute("SELECT pg_reload_conf()")
        for busy in (1, 3):
            receipts = []
            for index in range(busy):
                with connect(names[index]) as db:
                    db.execute(
                        "INSERT INTO demo.item VALUES('fair','latest') ON CONFLICT(k) DO UPDATE SET v=excluded.v"
                    )
                    ticket = db.execute(
                        "SELECT (redis_async.enqueue('a','item','fair')).seq"
                    ).fetchone()[0]
                    receipts.append((index, ticket))
            for index, ticket in receipts:
                with connect(names[index]) as db:
                    outcome = db.execute(
                        "SELECT (redis_async.wait_synced(ARRAY[('a',%s)::redis_async.receipt],25000)).outcome",
                        (ticket,),
                    ).fetchone()[0]
                    assert outcome == "applied"
                    assert redis(1, "GET", "demo:fair", db=8 + index) == "latest"
        for name in names:
            with connect(name) as db:
                stop = db.execute(
                    "SELECT redis_async.request_worker_stop()::text"
                ).fetchone()[0]
                assert (
                    db.execute(
                        "SELECT (redis_async.wait_worker_stopped(%s,25000)).outcome",
                        (stop,),
                    ).fetchone()[0]
                    == "stopped"
                )
    finally:
        c.execute("ALTER SYSTEM SET pg_redis_async.databases='queue'")
        c.execute("ALTER SYSTEM SET pg_redis_async.max_workers=4")
        c.execute("SELECT pg_reload_conf()")
        for name in names:
            c.execute(
                sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(
                    sql.Identifier(name)
                )
            )


def real_infrastructure_errors(c, q, enqueue, wait, redis):
    """R06 uses real Redis failure modes in addition to wrapped RESP errors."""
    scenarios = (
        (
            ("CONFIG", "SET", "maxmemory", "1"),
            ("CONFIG", "SET", "maxmemory", "0"),
            "oom",
        ),
        (("REPLICAOF", "127.0.0.1", "1"), ("REPLICAOF", "NO", "ONE"), "readonly"),
        (
            ("ACL", "SETUSER", "default", "resetkeys", "~__pg_redis_async:*"),
            ("ACL", "SETUSER", "default", "allkeys"),
            "acl",
        ),
        (
            ("ACL", "SETUSER", "default", "resetkeys", "~demo:*"),
            ("ACL", "SETUSER", "default", "allkeys"),
            "acl",
        ),
    )
    for enter, leave, expected in scenarios:
        try:
            redis(1, *enter)
            ticket = enqueue(c, "b", "one")
            eventually(
                lambda: q("SELECT error_code FROM redis_async.stats('b')") == expected
            )
            assert (
                q(
                    "SELECT event_attempts FROM redis_async.outbox_active WHERE seq=%s",
                    ticket,
                )
                == 0
            )
        finally:
            redis(1, *leave)
        assert wait("b", ticket) == "applied"


def metadata_and_net_aborts(c, q, enqueue, wait, relay):
    """R04 keeps malformed metadata unconfirmed and propagates failed _net."""
    definition = q(
        "SELECT pg_get_functiondef('redis_async._take_batch(jsonb,integer,integer)'::regprocedure)"
    )
    try:
        c.execute(
            """CREATE OR REPLACE FUNCTION redis_async._take_batch(j jsonb,max_rows integer DEFAULT 128,max_keys integer DEFAULT 32) RETURNS jsonb LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog,redis_async,pg_temp AS $$ SELECT '[{"bogus":true}]'::jsonb $$"""
        )
        ticket = enqueue(c, "b", "one")
        eventually(
            lambda: q("SELECT error_code FROM redis_async.stats('b')")
            == "metadata_invalid"
        )
        assert (
            q("SELECT state FROM redis_async.outbox_active WHERE seq=%s", ticket)
            == "pending"
        )
    finally:
        c.execute(definition)
    assert wait("b", ticket) == "applied"
    c.execute("""CREATE FUNCTION demo.abort_review_net() RETURNS trigger LANGUAGE plpgsql AS $$BEGIN IF NEW.net_failures>OLD.net_failures THEN RAISE EXCEPTION 'review injected net abort';END IF;RETURN NEW;END$$;
      CREATE TRIGGER review_net_abort BEFORE UPDATE ON redis_async.runtime FOR EACH ROW EXECUTE FUNCTION demo.abort_review_net();""")
    before = relay.counts["EVALSHA"]
    try:
        relay.inject(b"ERR opaque proxy failure")
        ticket = enqueue(c, "b", "one")
        assert relay.hit.wait(10)
        time.sleep(0.3)
        assert relay.counts["EVALSHA"] - before < 10
    finally:
        c.execute(
            "DROP TRIGGER review_net_abort ON redis_async.runtime;DROP FUNCTION demo.abort_review_net()"
        )
    assert wait("b", ticket) == "applied"


def projection_diagnostics(c, q, enqueue, wait, control, quiescent):
    """R09 function lookup, digest, timeout and plan diagnostics are distinct."""
    definitions = {
        "missing": 'SELECT \'{"operations":[],"noop":true}\'::jsonb',
        "digest": 'SELECT \'{"operations":[],"noop":true}\'::jsonb',
        "timeout": "SELECT demo.item_v1('slow', $2)",
        "schema": 'SELECT \'{"operations":[{"kind":"unknown"}]}\'::jsonb',
        "prefix": 'SELECT \'{"operations":[{"kind":"delete","keys":["other:bad"]}]}\'::jsonb',
        "limit": "SELECT jsonb_build_object('operations',(SELECT jsonb_agg(jsonb_build_object('kind','delete','keys',ARRAY['demo:x'])) FROM generate_series(1,129)))",
        "script": 'SELECT \'{"operations":[{"kind":"script","name":"forbidden","version":"v1","keys":["demo:x"],"args":[]}]}\'::jsonb',
    }
    errors = {
        "missing": "projector_missing",
        "digest": "projector_digest_mismatch",
        "timeout": "projector_timeout",
        "schema": "plan_schema_invalid",
        "prefix": "plan_prefix_forbidden",
        "limit": "plan_limit_exceeded",
        "script": "script_not_allowed",
    }
    for name, body in definitions.items():
        projector = "diag_" + name
        c.execute(
            f"CREATE FUNCTION demo.{projector}(text,jsonb) RETURNS jsonb LANGUAGE sql STABLE SET search_path=pg_catalog AS $fn${body}$fn$"
        )
        c.execute(
            "SELECT redis_async.register_projector(%s,'v1',%s::regprocedure)",
            (projector, f"demo.{projector}(text,jsonb)"),
        )
        c.execute(
            "SELECT redis_async.configure_projector_policy(%s,ARRAY['postgres']::regrole[],ARRAY['a'],ARRAY['demo:'])",
            (projector,),
        )
        c.execute("SELECT redis_async.activate_projector(%s,'v1')", (projector,))
        if name == "missing":
            c.execute(f"DROP FUNCTION demo.{projector}(text,jsonb)")
        if name == "digest":
            c.execute(
                "SELECT redis_async.set_projector_guard(%s,'v1','canonical')",
                (projector,),
            )
            c.execute(
                f'CREATE OR REPLACE FUNCTION demo.{projector}(text,jsonb) RETURNS jsonb LANGUAGE sql STABLE SET search_path=pg_catalog AS $fn$ SELECT \'{{"operations":[],"noop":true}}\'::jsonb WHERE $1 IS NOT NULL $fn$'
            )
        ticket = q("SELECT (redis_async.enqueue('a',%s,'diag')).seq", projector)
        eventually(
            lambda: q(
                "SELECT reason FROM redis_async.outbox_active WHERE seq=%s", ticket
            )
            == errors[name]
        )
        assert quiescent(control("a", False)) == "quiescent"
        c.execute(
            "SELECT redis_async.retire_receipts(ARRAY[('a',%s)::redis_async.receipt],'review_fixture')",
            (ticket,),
        )
        control("a", True)
    assert wait("a", enqueue(c, "a", "one")) == "applied"


def mutual_tls(c, q, enqueue, wait, redis, control, quiescent, creds, tls):
    """R10: a real TLS endpoint requires the configured client cert/key."""
    import json

    original = creds.read_bytes()
    try:
        assert quiescent(control("a", False)) == "quiescent"
        redis(0, "CONFIG", "SET", "tls-auth-clients", "yes")
        document = json.loads(original)
        document["credentials"]["a"]["client_certificate"] = (
            tls / "client.crt"
        ).read_text()
        document["credentials"]["a"]["client_key"] = (tls / "client.key").read_text()
        creds.write_text(json.dumps(document))
        creds.chmod(0o600)
        c.execute("SELECT redis_async.reload_credentials()")
        control("a", True)
        assert wait("a", enqueue(c, "a", "one")) == "applied"
        assert quiescent(control("a", False)) == "quiescent"
        for cert, key in (
            (None, None),
            ("expired-client.crt", "client.key"),
            ("wrong-client.crt", "wrong-client.key"),
        ):
            bad = json.loads(json.dumps(document))
            if cert:
                bad["credentials"]["a"]["client_certificate"] = (tls / cert).read_text()
                bad["credentials"]["a"]["client_key"] = (tls / key).read_text()
            else:
                bad["credentials"]["a"].pop("client_certificate", None)
                bad["credentials"]["a"].pop("client_key", None)
            creds.write_text(json.dumps(bad))
            creds.chmod(0o600)
            c.execute("SELECT redis_async.reload_credentials()")
            control("a", True)
            ticket = enqueue(c, "a", "one")
            eventually(lambda: q("SELECT failures FROM redis_async.stats('a')") > 0)
            assert (
                q(
                    "SELECT event_attempts FROM redis_async.outbox_active WHERE seq=%s",
                    ticket,
                )
                == 0
            )
            assert wait("b", enqueue(c, "b", "one")) == "applied"
            assert quiescent(control("a", False)) == "quiescent"
            creds.write_text(json.dumps(document))
            creds.chmod(0o600)
            c.execute("SELECT redis_async.reload_credentials()")
            control("a", True)
            assert wait("a", ticket) == "applied"
            assert quiescent(control("a", False)) == "quiescent"
    finally:
        redis(0, "CONFIG", "SET", "tls-auth-clients", "no")
        creds.write_bytes(original)
        creds.chmod(0o600)
        c.execute("SELECT redis_async.reload_credentials()")
        control("a", True)
    assert wait("a", enqueue(c, "a", "one")) == "applied"

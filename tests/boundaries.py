"""Real SQL privilege, MVCC, version and service-identity boundaries."""

from destinations import add

import concurrent.futures
import threading
import time

import psycopg


def expect_error(fn):
    try:
        fn()
    except psycopg.Error:
        return
    raise AssertionError("operation unexpectedly succeeded")


def eventually(f, seconds=15):
    until = time.monotonic() + seconds
    while not f():
        assert time.monotonic() < until, "condition timed out"
        time.sleep(0.03)


def exercise(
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
    ports,
    security_a,
    security_b,
):
    c.execute("""CREATE FUNCTION demo.changed() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$BEGIN
    PERFORM redis_async.enqueue('a','item',NEW.k); PERFORM redis_async.enqueue('b','item',NEW.k); RETURN NEW; END$$;
    CREATE TRIGGER test_trigger AFTER INSERT OR UPDATE ON demo.item FOR EACH ROW WHEN(NEW.k='trigger') EXECUTE FUNCTION demo.changed();
    GRANT USAGE ON SCHEMA demo TO app; GRANT INSERT ON demo.item TO app;""")
    with connect(user="app", auto=False) as app:
        app.execute("INSERT INTO demo.item VALUES('trigger','rolled back')")
        tickets = app.execute(
            "SELECT target,seq FROM unnest(redis_async.transaction_receipts(ARRAY['a','b']))"
        ).fetchall()
        assert len(tickets) == 2
        app.rollback()
        assert all(status(t, n) == "unknown" for t, n in tickets)
        app.execute("INSERT INTO demo.item VALUES('trigger','committed')")
        tickets = app.execute(
            "SELECT target,seq FROM unnest(redis_async.transaction_receipts(ARRAY['a','b']))"
        ).fetchall()
        app.commit()
        assert (
            all(wait(t, n) == "applied" for t, n in tickets)
            and redis(0, "GET", "demo:trigger")
            == redis(1, "GET", "demo:trigger")
            == "committed"
        )
    c.execute("DROP TRIGGER test_trigger ON demo.item")
    put("private", "invisible")
    c.execute(
        "ALTER TABLE demo.item ENABLE ROW LEVEL SECURITY; CREATE POLICY projection ON demo.item FOR SELECT TO redis_async_sender USING(k!='private')"
    )
    assert wait("b", enqueue(c, "b", "private")) == "applied" and not redis(
        1, "GET", "demo:private"
    )
    c.execute("ALTER TABLE demo.item DISABLE ROW LEVEL SECURITY")
    assert q(
        "SELECT (redis_async.database_stats()#>>'{worker_clock,last_sweep_unix_ms}')::bigint > 0"
    )
    # Exercise the native sender identity, including the PG15/16 connection
    # bootstrap path. Consumer SQL must never recover its initial privileges.
    c.execute("""CREATE FUNCTION demo.sender_identity(k text,ctx jsonb) RETURNS jsonb LANGUAGE sql STABLE SET search_path=pg_catalog AS $$
      SELECT jsonb_build_object('operations',jsonb_build_array(jsonb_build_object('kind','set','key','demo:identity','value',current_user||':'||session_user||':'||current_setting('session_authorization')||':'||current_setting('is_superuser'),'expiry',jsonb_build_object('kind','none'))))$$;
      CREATE FUNCTION demo.escalate(k text,ctx jsonb) RETURNS jsonb LANGUAGE plpgsql STABLE SET search_path=pg_catalog AS $$BEGIN
        PERFORM set_config(k,'postgres',false);
        RETURN '{"operations":[{"kind":"set","key":"demo:escalated","value":"unsafe","expiry":{"kind":"none"}}]}'::jsonb;
      END$$;
      SELECT redis_async.register_projector('identity','v1','demo.sender_identity(text,jsonb)');
      SELECT redis_async.configure_projector_policy('identity',ARRAY['postgres']::regrole[],ARRAY['a'],ARRAY['demo:']);
      SELECT redis_async.activate_projector('identity','v1');
      SELECT redis_async.register_projector('escalation','v1','demo.escalate(text,jsonb)');
      SELECT redis_async.configure_projector_policy('escalation',ARRAY['postgres']::regrole[],ARRAY['a'],ARRAY['demo:']);
      SELECT redis_async.activate_projector('escalation','v1');""")
    identity = q("SELECT (redis_async.enqueue('a','identity','check')).seq")
    assert wait("a", identity) == "applied"
    assert redis(0, "GET", "demo:identity") == (
        "redis_async_sender:redis_async_sender:redis_async_sender:off"
    )
    for setting in ("role", "session_authorization"):
        attempt = q("SELECT (redis_async.enqueue('a','escalation',%s)).seq", setting)
        eventually(
            lambda: q(
                "SELECT event_attempts>0 FROM redis_async.outbox_active WHERE seq=%s",
                attempt,
            )
        )
        assert not redis(0, "GET", "demo:escalated")
        assert quiescent(control("a", False)) == "quiescent"
        q(
            "SELECT redis_async.retire_receipts(ARRAY[('a',%s)::redis_async.receipt],'forbidden_role_change')",
            attempt,
        )
        control("a", True)
    assert quiescent(control("b", False)) == "quiescent"
    put("versioned", "source")
    old = q(
        "SELECT array_agg(x.seq) FROM unnest(redis_async.enqueue_batch('b','item',array_fill('versioned'::text,ARRAY[96])))x"
    )
    c.execute("""CREATE FUNCTION demo.item_v2(k text,ctx jsonb) RETURNS jsonb LANGUAGE sql STABLE SET search_path=pg_catalog AS $$SELECT CASE WHEN k='versioned' THEN '{"operations":[{"kind":"set","key":"demo:versioned","value":"v2","expiry":{"kind":"none"}}]}'::jsonb ELSE demo.item_v1(k,ctx) END$$;
    SELECT redis_async.register_projector('item','v2','demo.item_v2(text,jsonb)','{}',ARRAY['replace@v1']);SELECT redis_async.activate_projector('item','v2');""")
    last = enqueue(c, "b", "versioned")
    query = "SELECT status,count(*) FROM redis_async.receipt_status(ARRAY(SELECT ROW('b',s)::redis_async.receipt FROM unnest(%s::bigint[])s)) GROUP BY status"
    seen = threading.Event()

    def observe():
        with connect() as obs:
            for _ in range(3000):
                counts = dict(obs.execute(query, [old + [last]]))
                assert counts.get("unknown", 0) == 0 and sum(counts.values()) == 97
                seen.set()
                if counts.get("applied") == 97:
                    return
                time.sleep(0.002)
            raise AssertionError("version backlog failed to drain")

    with concurrent.futures.ThreadPoolExecutor(1) as pool:
        f = pool.submit(observe)
        assert seen.wait(3)
        control("b", True)
        f.result(timeout=15)
    assert redis(1, "GET", "demo:versioned") == "v2"
    c.execute("SELECT redis_async.activate_projector('item','v1')")
    # A projector cannot bypass the prefix or mutate the fence. Timeout is actually delivered in a native worker.
    for k in ("slow", "forbidden"):
        n = enqueue(c, "a", k)
        started = time.monotonic()
        eventually(
            lambda n=n: q(
                "SELECT event_attempts>0 FROM redis_async.outbox_active WHERE seq=%s", n
            )
        )
        assert k != "slow" or time.monotonic() - started < 0.9
        assert quiescent(control("a", False)) == "quiescent"
        assert (
            q(
                "SELECT redis_async.retire_receipts(ARRAY[('a',%s)::redis_async.receipt],'invalid_test_plan')",
                n,
            )
            == 1
        )
        control("a", True)
    # Partial Redis script effects are real: repair second key, retry exactly the same ticket.
    c.execute("""CREATE FUNCTION demo.partial(k text,ctx jsonb) RETURNS jsonb LANGUAGE sql STABLE SET search_path=pg_catalog AS $$SELECT '{"operations":[{"kind":"set","key":"demo:partial1","value":"written","expiry":{"kind":"none"}},{"kind":"json_set","key":"demo:partial2","value":{"fixed":true},"expiry":{"kind":"none"}}]}'::jsonb$$;
    SELECT redis_async.register_projector('partial','v1','demo.partial(text,jsonb)');SELECT redis_async.configure_projector_policy('partial',ARRAY['postgres']::regrole[],ARRAY['a'],ARRAY['demo:']);SELECT redis_async.activate_projector('partial','v1');""")
    redis(0, "SET", "demo:partial2", "wrong-type")
    n = q("SELECT (redis_async.enqueue('a','partial','test')).seq")
    eventually(
        lambda: q(
            "SELECT event_attempts>0 FROM redis_async.outbox_active WHERE seq=%s", n
        )
    )
    assert status("a", n) == "pending" and redis(0, "GET", "demo:partial1") == "written"
    redis(0, "DEL", "demo:partial2")
    assert (
        wait("a", n) == "applied"
        and redis(0, "JSON.GET", "demo:partial2") == '{"fixed":true}'
    )
    for target, port, db, security, settings, expected in [
        (
            "wrongtls",
            ports[0],
            5,
            security_a,
            {"tls_server_name": "wrong.test"},
            "tls_verify",
        ),
        ("wrongdb", relay.port, 100, security_b, {"tls_mode": "disabled"}, "select_db"),
    ]:
        add(c, target, "127.0.0.1", security, port=port, db=db, **settings)
        control(target, True)
        eventually(
            lambda target=target, expected=expected: (
                q("SELECT error_code FROM redis_async.stats(%s)", target) == expected
            )
        )
        assert quiescent(control(target, False)) == "quiescent"
        c.execute(
            "SELECT redis_async.retire_target(%s,'invalid_configuration')", [target]
        )
    # Canonical definition guarding is explicit; default "none" permits replacement.
    c.execute("SELECT redis_async.set_projector_guard('partial','v1','canonical')")
    # Guarded body changes fail only those tickets.
    c.execute(
        'CREATE OR REPLACE FUNCTION demo.partial(k text,ctx jsonb) RETURNS jsonb LANGUAGE sql STABLE SET search_path=pg_catalog AS $$SELECT \'{"noop":true,"operations":[]}\'::jsonb$$'
    )
    n = q("SELECT (redis_async.enqueue('a','partial','changed')).seq")
    eventually(
        lambda: q(
            "SELECT event_attempts>0 FROM redis_async.outbox_active WHERE seq=%s", n
        )
    )
    assert quiescent(control("a", False)) == "quiescent"
    q(
        "SELECT redis_async.retire_receipts(ARRAY[('a',%s)::redis_async.receipt],'changed_definition')",
        n,
    )
    control("a", True)
    print(
        "PASS transactional trigger, RLS, monitoring, version ordering, snapshot migration, timeouts, partial writes, and invalid service identities",
        flush=True,
    )

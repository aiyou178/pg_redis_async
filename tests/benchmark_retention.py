"""Exercise real sender expiry with a five-second window and pre-aged receipts."""

from concurrent.futures import ThreadPoolExecutor
from functools import partial
import time
from datetime import timedelta

from psycopg import sql


WINDOW = timedelta(seconds=5)


def seed_receipts(db, count, state, at):
    with db.transaction():
        db.execute("SELECT redis_async._ensure_terminal_partition(%s)", (at,))
        assert db.execute(
            "SELECT redis_async._reserve_pair('a',0,0,%s)", (count,)
        ).fetchone()[0] == [0, 0]
        db.execute(
            """INSERT INTO redis_async.receipt_terminal(target,seq,owner_role,state,terminal_at,reason)
            SELECT 'a',nextval(pg_get_serial_sequence('redis_async.outbox_active','seq')),
            current_user::regrole::oid,%s,%s,'benchmark_debt' FROM generate_series(1,%s)""",
            (state, at, count),
        )


def watch_expiry(connect, enqueue):
    # Two real ACKs on B keep probe writes out of the A throughput measurement.
    # All ages use PostgreSQL time. The client clock only bounds a stalled run.
    with connect() as db:
        assert db.execute(
            "SELECT applied FROM redis_async.retention_policy"
        ).fetchone() == (WINDOW,)
        tickets = [enqueue(db, "b", "one")]
        applied_at = {}
        last_visible = None
        deadline = time.monotonic() + WINDOW.total_seconds() + 5
        while time.monotonic() < deadline:
            rows = db.execute(
                """SELECT s.seq,s.status,t.terminal_at,statement_timestamp()
                   FROM redis_async.receipt_status(ARRAY(
                       SELECT ('b',n)::redis_async.receipt FROM unnest(%s::bigint[]) n)) s
                   LEFT JOIN redis_async.receipt_terminal t USING(target,seq)""",
                (tickets,),
            ).fetchall()
            states = {seq: state for seq, state, _, _ in rows}
            assert states.keys() == set(tickets), states
            for seq, state, at, _ in rows:
                if state == "applied" and at is not None:
                    applied_at.setdefault(seq, at)
            observed = rows[0][3]
            older = tickets[0]
            if states[older] == "unknown":
                assert older in applied_at and len(tickets) == 2, states
                newer = tickets[1]
                assert states[newer] == "applied" and newer in applied_at, states
                assert (
                    applied_at[older] + WINDOW <= observed < applied_at[newer] + WINDOW
                )
                return {
                    "target": "b",
                    "older": older,
                    "newer": newer,
                    "terminal_at": applied_at,
                    "last_seen_applied": last_visible,
                    "first_seen_unknown": observed,
                    "older_age_seconds": (observed - applied_at[older]).total_seconds(),
                    "newer_age_seconds": (observed - applied_at[newer]).total_seconds(),
                    "final_status": states,
                }
            assert states[older] in ("pending", "applied"), states
            if states[older] == "applied":
                last_visible = observed
            if (
                len(tickets) == 1
                and older in applied_at
                and observed >= applied_at[older] + WINDOW / 2
            ):
                tickets.append(enqueue(db, "b", "one"))
            time.sleep(0.05)
        raise AssertionError(
            f"sender did not expire the older receipt in time: {tickets}, {states}"
        )


def simulate_expiry(db, connect, enqueue, load):
    # While the reference policy is active, a minute-old cohort is protected.
    # Shortening only applied retention during load releases the entire cohort.
    applied, retired, at = db.execute(
        """SELECT applied,retired,statement_timestamp()-interval '1 minute'
           FROM redis_async.retention_policy"""
    ).fetchone()
    seeded = 10_000
    seed_receipts(db, seeded, "applied", at)
    remaining = {}

    def census(label):
        observed, count = db.execute(
            """SELECT statement_timestamp(),count(*) FROM redis_async.receipt_terminal
               WHERE target='a' AND terminal_at=%s AND reason='benchmark_debt'""",
            (at,),
        ).fetchone()
        remaining[label] = {"at": observed, "remaining": count}

    try:
        with ThreadPoolExecutor(max_workers=1) as executor:
            probe = None

            def release():
                nonlocal probe
                db.execute("SELECT redis_async.set_retention(%s,%s)", (WINDOW, retired))
                probe = executor.submit(watch_expiry, connect, enqueue)

            result = load(seeded, census, release)
            census("after_drain")
            witness = probe.result()
        assert remaining["before_release"]["remaining"] == seeded, remaining
        before = remaining["before_release"]
        at_deadline = remaining["after_deadline"]
        return result, {
            "simulated_retention_seconds": int(WINDOW.total_seconds()),
            "reference_policy_hours": applied.total_seconds() / 3600,
            "known_seeded_due": seeded,
            "debt_census": remaining,
            "seeded_rows_removed_per_second": (seeded - at_deadline["remaining"])
            / (at_deadline["at"] - before["at"]).total_seconds(),
            "witness": witness,
        }
    finally:
        db.execute("SELECT redis_async.set_retention(%s,%s)", (applied, retired))


def trace_cleanup_passes(db, retain, seed, load):
    # The throughput phase already finished. Observe a separate debt load via
    # the existing aggregated deletion ledger, once per target/day/chunk.
    count = 40_000
    db.execute("SELECT redis_async.set_retention('365 days','365 days')")
    (at,) = db.execute(
        "SELECT now()-%s::interval-interval '1 minute'", (retain,)
    ).fetchone()
    seed(count, "applied", at)
    with db.transaction():
        db.execute(
            """CREATE UNLOGGED TABLE demo.bench_clean_pass
               (xid xid8, pid integer, started timestamptz, applied bigint, retired bigint);
               CREATE FUNCTION demo.log_clean_chunk() RETURNS trigger LANGUAGE plpgsql
               SET search_path=pg_catalog AS $$
               DECLARE a bigint:=NEW.applied; r bigint:=NEW.retired;
               BEGIN
                 IF TG_OP='UPDATE' THEN a:=a-OLD.applied; r:=r-OLD.retired; END IF;
                 INSERT INTO demo.bench_clean_pass VALUES
                     (pg_current_xact_id(),pg_backend_pid(),transaction_timestamp(),a,r);
                 RETURN NULL;
               END $$;
               CREATE TRIGGER bench_clean_chunk AFTER INSERT OR UPDATE
               ON redis_async.terminal_partition_deletes FOR EACH ROW
               EXECUTE FUNCTION demo.log_clean_chunk()"""
        )
    try:
        phase = load(count)
        passes = db.execute(
            """WITH passes AS (
                 SELECT xid,pid,started,max(pg_xact_commit_timestamp(xmin)) AS recorded,
                        sum(applied)::bigint AS applied,sum(retired)::bigint AS retired
                 FROM demo.bench_clean_pass GROUP BY xid,pid,started)
               SELECT jsonb_build_object(
                     'xid',xid::text,'pid',pid,'start',started,'commit_record',recorded,
                     'applied',applied,'retired',retired,
                     'start_to_commit_record_ms',extract(epoch FROM recorded-started)*1000,
                     'start_to_start_ms',extract(epoch FROM started-lag(started)
                          OVER (ORDER BY started,xid))*1000)
               FROM passes ORDER BY started,xid"""
        ).fetchall()
        return {
            "seeded_applied": count,
            "nonempty_passes": [row[0] for row in passes],
            "concurrent_load": phase,
        }
    finally:
        with db.transaction():
            db.execute(
                """DROP TRIGGER bench_clean_chunk ON redis_async.terminal_partition_deletes;
                   DROP FUNCTION demo.log_clean_chunk(); DROP TABLE demo.bench_clean_pass"""
            )
            db.execute("SELECT redis_async.set_retention(%s,'7 days')", (retain,))


def same_partition_plans(db, cutoff, retained_at, seed):
    # All three populations occupy the same attached child. Resolve it from real
    # tuples so a parent plan that prunes the million rows cannot satisfy the probe.
    [(oid, retained)] = db.execute(
        """SELECT tableoid, count(*) FROM redis_async.receipt_terminal
           WHERE terminal_at=%s GROUP BY tableoid""",
        (retained_at,),
    ).fetchall()
    assert retained == 1_000_000
    (name,) = db.execute(
        """SELECT c.relname FROM pg_class c JOIN pg_inherits i ON i.inhrelid=c.oid
           WHERE c.oid=%s AND i.inhparent='redis_async.receipt_terminal'::regclass""",
        (oid,),
    ).fetchone()
    child = sql.Identifier("redis_async", name)
    select_due = sql.SQL(
        """SELECT target,seq,terminal_at FROM {} WHERE state=%s AND terminal_at<=%s
           ORDER BY terminal_at LIMIT 500 FOR UPDATE SKIP LOCKED"""
    ).format(child)
    explain = sql.SQL("EXPLAIN (ANALYZE, BUFFERS, WAL, FORMAT JSON) ")
    delete_due = sql.SQL(
        """WITH applied AS MATERIALIZED ({}), retired AS MATERIALIZED ({}),
           due AS (SELECT * FROM applied UNION ALL SELECT * FROM retired)
           DELETE FROM redis_async.receipt_terminal r USING due
           WHERE (r.target,r.seq,r.terminal_at)=(due.target,due.seq,due.terminal_at)
           RETURNING r.seq"""
    ).format(select_due, select_due)

    def measure(applied, retired):
        selections = {}
        for state, expected in (("applied", applied), ("retired", retired)):
            with db.transaction(force_rollback=True):
                plan = db.execute(explain + select_due, (state, cutoff)).fetchone()[0]
                root = plan[0]["Plan"]
                assert root["Actual Rows"] == min(500, expected)
                nodes = [root]
                while nodes:
                    node = nodes.pop()
                    if node.get("Relation Name") == name and node["Actual Loops"] > 0:
                        break
                    nodes.extend(node.get("Plans", []))
                else:
                    raise AssertionError(f"expiry selection did not visit {name}")
                selections[state] = plan
        with db.transaction(force_rollback=True):
            deletion = db.execute(
                explain + delete_due, ("applied", cutoff, "retired", cutoff)
            ).fetchone()[0]
            assert deletion[0]["Plan"]["Actual Rows"] == min(500, applied) + min(
                500, retired
            )
        return {
            "eligible": {"applied": applied, "retired": retired},
            "select": selections,
            "delete": deletion,
        }

    due_at = cutoff - timedelta(minutes=1)
    observed = {
        "partition": name,
        "retained_rows": retained,
        "synthetic_cutoff_utc": cutoff.isoformat(),
        "retained_at": retained_at.isoformat(),
        "due_at": due_at.isoformat(),
    }
    with db.transaction(force_rollback=True):
        observed["none_due"] = measure(0, 0)
        seed(100, "applied", due_at)
        seed(100, "retired", due_at)
        observed["mixed_due"] = measure(100, 100)
        for _ in range(5):
            seed(20000, "applied", due_at)
        db.execute(sql.SQL("ANALYZE {}").format(child))
        observed["large_debt"] = measure(100100, 100)
    # Reclaim the aborted diagnostic rows before measuring concurrent cleanup.
    db.execute(sql.SQL("VACUUM (ANALYZE) {}").format(child))
    assert db.execute(sql.SQL("SELECT count(*) FROM {}").format(child)).fetchone() == (
        retained,
    )
    return observed


def cleanup_experiment(db, retain, load):
    def plans():
        return {
            state: db.execute(
                """EXPLAIN (ANALYZE, BUFFERS, WAL, FORMAT JSON)
            SELECT target,seq,terminal_at FROM redis_async.receipt_terminal
            WHERE state=%s AND terminal_at<=statement_timestamp()-%s::interval
            ORDER BY terminal_at LIMIT 500 FOR UPDATE SKIP LOCKED""",
                (state, age),
            ).fetchone()[0]
            for state, age in (("applied", retain), ("retired", "7 days"))
        }

    db.execute("SELECT redis_async.set_retention('365 days','365 days')")

    seed = partial(seed_receipts, db)

    cutoff = db.execute(
        """SELECT ((clock_timestamp() AT TIME ZONE 'UTC')::date + 1 + time '12:00')
                  AT TIME ZONE 'UTC'"""
    ).fetchone()[0]
    retained_at = cutoff + timedelta(minutes=1)
    for _ in range(20):
        seed(50000, "applied", retained_at)
    db.execute("ANALYZE redis_async.receipt_terminal")
    child_probe = same_partition_plans(db, cutoff, retained_at, seed)
    observed = {"million_retained": plans()}
    applied_at, retired_at = db.execute(
        """SELECT now()-%s::interval-interval '1 minute',now()-interval '7 days 1 minute'""",
        (retain,),
    ).fetchone()
    seed(100, "applied", applied_at)
    last_seq_sql = (
        "SELECT currval(pg_get_serial_sequence('redis_async.outbox_active','seq'))"
    )
    expired_seq = db.execute(last_seq_sql).fetchone()[0]
    seed(100, "retired", retired_at)
    observed["mixed_due"] = plans()
    for _ in range(5):
        seed(20000, "applied", applied_at)
    observed["large_debt"] = plans()
    db.execute("ANALYZE redis_async.receipt_terminal")
    observed["large_debt_analyzed"] = plans()
    (protected_at,) = db.execute(
        "SELECT statement_timestamp()-%s::interval+interval '15 minutes'", (retain,)
    ).fetchone()
    seed(1, "applied", protected_at)
    protected_seq = db.execute(last_seq_sql).fetchone()[0]
    boundary = db.execute("SELECT clock_timestamp()").fetchone()[0]

    def debt(cutoff):
        return db.execute(
            """SELECT count(*) FROM redis_async.receipt_terminal
           WHERE (state='applied' AND terminal_at<=%s::timestamptz-%s::interval)
           OR (state='retired' AND terminal_at<=%s::timestamptz-interval '7 days')""",
            (cutoff, retain, cutoff),
        ).fetchone()[0]

    original = debt(boundary)
    # All receipts that can mature during this short debt phase already exist.
    # Copy their expiry schedule without holding a snapshot on the live queue.
    horizon = boundary + timedelta(minutes=10)
    db.execute(
        """CREATE TEMP TABLE bench_maturing AS
           SELECT expires_at,count(*) AS receipt_count FROM (
             SELECT terminal_at+%s::interval AS expires_at FROM redis_async.receipt_terminal
             WHERE state='applied' AND terminal_at>%s::timestamptz-%s::interval
               AND terminal_at<=%s::timestamptz-%s::interval
             UNION ALL
             SELECT terminal_at+interval '7 days' FROM redis_async.receipt_terminal
             WHERE state='retired' AND terminal_at>%s::timestamptz-interval '7 days'
               AND terminal_at<=%s::timestamptz-interval '7 days'
           ) m GROUP BY expires_at""",
        (retain, boundary, retain, horizon, retain, boundary, horizon),
    )
    census = {}

    def observe(label):
        # Both counts see one snapshot. The original cutoff stays fixed, while
        # the second includes every proof due at this observation.
        at, old_due, all_due = db.execute(
            """WITH due AS (
                 SELECT terminal_at<=%s::timestamptz-%s::interval AS original
                 FROM redis_async.receipt_terminal
                 WHERE state='applied' AND terminal_at<=statement_timestamp()-%s::interval
                 UNION ALL
                 SELECT terminal_at<=%s::timestamptz-interval '7 days'
                 FROM redis_async.receipt_terminal
                 WHERE state='retired' AND terminal_at<=statement_timestamp()-interval '7 days')
               SELECT statement_timestamp(),count(*) FILTER (WHERE original),count(*) FROM due""",
            (boundary, retain, retain, boundary),
        ).fetchone()
        matured = None
        if at <= horizon:
            (matured,) = db.execute(
                "SELECT coalesce(sum(receipt_count),0)::bigint FROM pg_temp.bench_maturing WHERE expires_at<=%s",
                (at,),
            ).fetchone()
        assert old_due <= original and old_due <= all_due
        assert matured is None or all_due <= original + matured
        census[label] = {
            "observed_at": at.isoformat(),
            "original_remaining": old_due,
            "all_overdue": all_due,
            "newly_due_since_boundary": matured,
            "removed_since_boundary": original + matured - all_due
            if matured is not None
            else None,
        }

    start = time.monotonic()
    result = load(original, observe)
    observe("after_drain")
    # Look up exact tickets after the timed phase. A slow cleaner can leave
    # overdue work, but must keep the ticket still inside its retention window.
    checked_at, protected_in_window, statuses = db.execute(
        """SELECT statement_timestamp(), statement_timestamp()<%s::timestamptz+%s::interval,
                  jsonb_object_agg(seq::text,status)
           FROM redis_async.receipt_status(ARRAY[('a',%s)::redis_async.receipt,
                                                  ('a',%s)::redis_async.receipt])""",
        (protected_at, retain, expired_seq, protected_seq),
    ).fetchone()
    assert protected_in_window and statuses[str(protected_seq)] == "applied"
    if census["after_drain"]["original_remaining"] == 0:
        assert statuses[str(expired_seq)] == "unknown"
    db.execute("DROP TABLE pg_temp.bench_maturing")
    gross = result["receipt_counter_delta"]
    experiment = {
        "selection_plans": observed,
        "same_partition_plans": child_probe,
        "known_seeded_due": 100200,
        "initial_expired": original,
        "original_cutoff": boundary.isoformat(),
        "cutoff_receipts": {
            "checked_at": checked_at.isoformat(),
            "expired": {
                "seq": expired_seq,
                "terminal_at": applied_at.isoformat(),
                "status": statuses[str(expired_seq)],
            },
            "protected": {
                "seq": protected_seq,
                "terminal_at": protected_at.isoformat(),
                "status": statuses[str(protected_seq)],
            },
        },
        "maturity_schedule_through": horizon.isoformat(),
        "debt_census": census,
        "old_debt_remaining": census["after_drain"]["original_remaining"],
        "all_overdue_at_finish": census["after_drain"]["all_overdue"],
        "gross_row_expiry": gross.get("row_expiry", 0),
        "partition_expiry": gross.get("partition_expiry", 0),
        "early_eviction": gross.get("early_eviction", 0),
        "elapsed_including_setup_and_drain": time.monotonic() - start,
        "concurrent_load": result,
    }
    experiment["pass_trace"] = trace_cleanup_passes(db, retain, seed, load)
    return experiment

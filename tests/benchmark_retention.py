"""Measure indexed expiry and known debt separately from filling a real window."""

import time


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

    def seed(count, state, age):
        with db.transaction():
            at = db.execute("SELECT now()-%s::interval", (age,)).fetchone()[0]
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

    for _ in range(20):
        seed(50000, "applied", "0 seconds")
    db.execute("ANALYZE redis_async.receipt_terminal")
    observed = {"million_retained": plans()}
    seed(100, "applied", retain + " 1 minute")
    seed(100, "retired", "7 days 1 minute")
    observed["mixed_due"] = plans()
    for _ in range(5):
        seed(20000, "applied", retain + " 1 minute")
    observed["large_debt"] = plans()
    db.execute("ANALYZE redis_async.receipt_terminal")
    observed["large_debt_analyzed"] = plans()
    boundary = db.execute("SELECT clock_timestamp()").fetchone()[0]

    def debt(cutoff):
        return db.execute(
            """SELECT count(*) FROM redis_async.receipt_terminal
           WHERE (state='applied' AND terminal_at<=%s::timestamptz-%s::interval)
           OR (state='retired' AND terminal_at<=%s::timestamptz-interval '7 days')""",
            (cutoff, retain, cutoff),
        ).fetchone()[0]

    original = debt(boundary)
    start = time.monotonic()
    result = load(original)
    remaining_original = debt(boundary)
    gross = result["receipt_counter_delta"]
    return {
        "selection_plans": observed,
        "known_seeded_due": 100200,
        "initial_expired": original,
        "old_debt_remaining": remaining_original,
        "all_overdue_at_finish": debt(
            db.execute("SELECT clock_timestamp()").fetchone()[0]
        ),
        "gross_row_expiry": gross.get("row_expiry", 0),
        "partition_expiry": gross.get("partition_expiry", 0),
        "early_eviction": gross.get("early_eviction", 0),
        "elapsed_including_setup_and_drain": time.monotonic() - start,
        "concurrent_load": result,
    }

"""B01–B06 measured workloads on integration.py's disposable topology only.

The driver records observations and configuration, not success claims. A short
run cannot qualify retention equilibrium or the full hardware/RTT matrix.
"""

import concurrent.futures
import json
import os
import platform
import subprocess
import threading
import time
from pathlib import Path


def quantiles(values):
    ordered = sorted(values)
    return {
        f"p{int(p * 100)}": ordered[min(len(ordered) - 1, int(len(ordered) * p))]
        if ordered
        else None
        for p in (0.5, 0.95, 0.99)
    }


def benchmark(
    case,
    seconds,
    output,
    connect,
    c,
    redis,
    relay,
    enqueue,
    wait,
    rtt_ms=0.5,
    writers=None,
    retention_hours=1,
    isolation="blackhole",
    baseline=True,
    hold_ms=500,
):
    if seconds < 1 or rtt_ms < 0 or retention_hours not in (1, 24):
        raise ValueError("invalid benchmark duration/RTT/retention")
    writers = writers or {"B04": 100, "B06": 64}.get(case, 32)
    if not 1 <= writers <= (32 if case == "B01" else 100):
        raise ValueError("writer count outside the case limit")
    old_delay = relay.delay
    lock = threading.Lock()
    observer = threading.Semaphore(8)
    hot = [f"bench_hot_{i}" for i in range(100)]
    target = "b" if case == "B01" else "a"
    rate = {"B02": 10000, "B03": 500, "B06": 200}.get(case)
    retain = f"{retention_hours} hours"
    c.execute(
        'SELECT redis_async.configure_limits(\'{"terminal_rows":100000000,"terminal_bytes":25600000000}\')'
    )
    for name in ("a", "b"):
        c.execute(
            'SELECT redis_async.configure_limits(\'{"terminal_rows":100000000,"terminal_bytes":25600000000}\',%s)',
            (name,),
        )
    c.execute("SELECT redis_async.set_retention(%s,'7 days')", (retain,))
    if case == "B01":
        c.execute("SELECT redis_async.set_target_pool('b',1,4)")
        c.execute(
            "SELECT redis_async.set_target_options('b','{\"max_inflight_batches\":4,\"batch_keys\":32}')"
        )
        relay.delay = rtt_ms / 2000
    if case == "B05" and isolation == "slow_projection":
        c.execute("""CREATE FUNCTION demo.bench_slow(k text,ctx jsonb) RETURNS jsonb LANGUAGE plpgsql STABLE SET search_path=pg_catalog AS $$BEGIN PERFORM pg_sleep(.1);RETURN demo.item_v1(k,ctx);END$$;
          SELECT redis_async.register_projector('bench_slow','v1','demo.bench_slow(text,jsonb)');
          SELECT redis_async.configure_projector_policy('bench_slow',ARRAY['postgres']::regrole[],ARRAY['b'],ARRAY['demo:']);
          SELECT redis_async.activate_projector('bench_slow','v1');""")

    def setup(database):
        with connect(database) as db:
            if database != "queue":
                db.execute(
                    "CREATE SCHEMA demo;CREATE TABLE demo.item(k text PRIMARY KEY,v text NOT NULL)"
                )
            db.execute(
                "INSERT INTO demo.item SELECT k,'initial' FROM unnest(%s::text[])k ON CONFLICT(k) DO NOTHING",
                (hot,),
            )

    def phase(database, extended):
        samples = {
            "dml_enqueue_ms": [],
            "commit_ms": [],
            "client_commit_to_confirm_ms": [],
            "ack_to_wait_return_ms": [],
        }
        errors = []
        submitted = 0
        max_storage = {"active": 0, "dirty": 0, "terminal": 0}
        cpu_ticks = {}
        initial_cpu = {}
        for (pid,) in c.execute("SELECT pid FROM pg_stat_activity"):
            try:
                fields = Path(f"/proc/{pid}/stat").read_text().split(") ", 1)[1].split()
                initial_cpu[pid] = int(fields[11]) + int(fields[12])
            except (OSError, ValueError, IndexError):
                pass
        deadline = time.monotonic() + seconds
        wal_before = c.execute("SELECT wal_bytes FROM pg_stat_wal").fetchone()[0]
        applied_before = c.execute(
            "SELECT coalesce(sum((limits->>'total_applied')::bigint),0) FROM redis_async.stats()"
        ).fetchone()[0]
        stats_before = c.execute(
            "SELECT to_jsonb(s) FROM pg_stat_database s WHERE datname=%s", (database,)
        ).fetchone()[0]
        stop = threading.Event()

        def slow_target():
            with connect() as db:
                while not stop.is_set():
                    if isolation == "slow_projection":
                        db.execute("SELECT redis_async.enqueue('b','bench_slow','one')")
                    else:
                        enqueue(db, "b", "one")
                    stop.wait(0.05)

        def work(index):
            nonlocal submitted
            counter = 0
            with connect(database, auto=False) as db:
                while time.monotonic() < deadline:
                    started = time.monotonic()
                    amount = 100 if case == "B02" else 1
                    try:
                        key = f"bench_{index}_{counter}"
                        if case == "B02":
                            db.execute(
                                "UPDATE demo.item SET v=%s WHERE k=ANY(%s)", (key, hot)
                            )
                            if extended:
                                db.execute(
                                    "SELECT redis_async.mark_dirty_batch('b','item',%s)",
                                    (hot,),
                                )
                            ticket = None
                        else:
                            db.execute(
                                "INSERT INTO demo.item VALUES(%s,%s) ON CONFLICT(k) DO UPDATE SET v=excluded.v",
                                (key, key),
                            )
                            ticket = enqueue(db, target, key) if extended else None
                        dml_finished = time.monotonic()
                        if case == "B04":
                            time.sleep(hold_ms / 1000)
                        commit_started = time.monotonic()
                        db.commit()
                        committed = time.monotonic()
                        with lock:
                            samples["dml_enqueue_ms"].append(
                                (dml_finished - started) * 1000
                            )
                            samples["commit_ms"].append(
                                (committed - commit_started) * 1000
                            )
                            submitted += amount
                        # Sample exact receipts, not sequence ranges. B06 observes
                        # every transaction; other cases sample 1/128 to limit load.
                        if (
                            extended
                            and ticket
                            and (case == "B06" or counter % 128 == 0)
                        ):
                            with observer if case != "B06" else _NoLimit():
                                outcome = db.execute(
                                    "SELECT (redis_async.wait_synced(ARRAY[(%s,%s)::redis_async.receipt],30000)).outcome",
                                    (target, ticket),
                                ).fetchone()[0]
                                arrived = time.time()
                                confirmed = time.monotonic()
                                terminal = db.execute(
                                    "SELECT terminal_at FROM redis_async.receipt_terminal WHERE target=%s AND seq=%s",
                                    (target, ticket),
                                ).fetchone()
                                db.commit()
                                if outcome == "applied" and terminal:
                                    with lock:
                                        samples["client_commit_to_confirm_ms"].append(
                                            max(0, (confirmed - committed) * 1000)
                                        )
                                        samples["ack_to_wait_return_ms"].append(
                                            max(
                                                0,
                                                (arrived - terminal[0].timestamp())
                                                * 1000,
                                            )
                                        )
                        counter += 1
                        if rate:
                            time.sleep(
                                max(
                                    0,
                                    amount * writers / rate
                                    - (time.monotonic() - started),
                                )
                            )
                    except Exception as error:
                        db.rollback()
                        with lock:
                            errors.append(
                                getattr(error, "sqlstate", type(error).__name__)
                            )
                        break

        if extended and case in ("B02", "B05"):
            relay.online = not (case == "B02" or isolation == "blackhole")
        slow = None
        if extended and case == "B05":
            slow = threading.Thread(target=slow_target)
            slow.start()
        try:
            with concurrent.futures.ThreadPoolExecutor(writers) as executor:
                futures = [executor.submit(work, i) for i in range(writers)]
                while time.monotonic() < deadline:
                    if (
                        extended
                        and case == "B02"
                        and time.monotonic() >= deadline - seconds + 30
                    ):
                        relay.online = True
                    if extended:
                        usage = c.execute(
                            "SELECT redis_async.database_stats()"
                        ).fetchone()[0]
                        for name, value in (
                            ("active", usage["quota"]["active_rows"]),
                            ("terminal", usage["quota"]["reserved_terminal_rows"]),
                            ("dirty", usage["quota"]["dirty"]),
                        ):
                            max_storage[name] = max(max_storage[name], value)
                    # Sample private-cluster PG PIDs. Missing /proc is explicit
                    # (e.g. macOS); this is not an exact process-accounting tool.
                    for (pid,) in c.execute("SELECT pid FROM pg_stat_activity"):
                        try:
                            text = (
                                Path(f"/proc/{pid}/stat")
                                .read_text()
                                .split(") ", 1)[1]
                                .split()
                            )
                            cpu_ticks[pid] = max(
                                cpu_ticks.get(pid, 0), int(text[11]) + int(text[12])
                            )
                        except (OSError, ValueError, IndexError):
                            pass
                    time.sleep(0.1)
                for future in futures:
                    future.result()
        finally:
            stop.set()
            if slow:
                slow.join(10)
            relay.online = True
        applied_at_deadline = c.execute(
            "SELECT coalesce(sum((limits->>'total_applied')::bigint),0) FROM redis_async.stats()"
        ).fetchone()[0]
        drain = time.monotonic()
        if extended:
            while (
                c.execute(
                    "SELECT EXISTS(SELECT FROM redis_async.outbox_active WHERE state IN('pending','retry')) OR EXISTS(SELECT FROM redis_async.dirty_set WHERE state IN('pending','retry'))"
                ).fetchone()[0]
                and time.monotonic() - drain < 120
            ):
                time.sleep(0.02)
        wal_after = c.execute("SELECT wal_bytes FROM pg_stat_wal").fetchone()[0]
        return {
            "submitted": submitted,
            "submitted_per_second": submitted / seconds,
            "applied_in_window": int(applied_at_deadline - applied_before),
            "applied_per_second": float(applied_at_deadline - applied_before) / seconds,
            "latency_ms": {key: quantiles(values) for key, values in samples.items()},
            "errors": errors,
            "max_storage": max_storage,
            "wal_bytes_including_drain": int(wal_after - wal_before),
            "sampled_pg_cpu_ticks": sum(
                max(0, ticks - initial_cpu.get(pid, 0))
                for pid, ticks in cpu_ticks.items()
            )
            if cpu_ticks
            else None,
            "clock_ticks_per_second": os.sysconf("SC_CLK_TCK"),
            "database_bytes": c.execute(
                "SELECT pg_database_size(%s)", (database,)
            ).fetchone()[0],
            "database_stats_before": stats_before,
            "database_stats_after": c.execute(
                "SELECT to_jsonb(s) FROM pg_stat_database s WHERE datname=%s",
                (database,),
            ).fetchone()[0],
            "drain_seconds": time.monotonic() - drain,
            "remaining": c.execute("SELECT redis_async.database_stats()").fetchone()[0]
            if extended
            else None,
        }

    baseline_result = None
    try:
        if baseline:
            c.execute("CREATE DATABASE benchmark_baseline")
            try:
                setup("benchmark_baseline")
                baseline_result = phase("benchmark_baseline", False)
            finally:
                c.execute("DROP DATABASE benchmark_baseline WITH (FORCE)")
        setup("queue")
        result = phase("queue", True)
        output_data = {
            "case": case,
            "source_commit": subprocess.check_output(
                ["git", "rev-parse", "HEAD"], text=True
            ).strip(),
            "working_tree": subprocess.check_output(
                ["git", "status", "--porcelain"], text=True
            ),
            "postgres": c.execute("SHOW server_version").fetchone()[0],
            "redis_a": redis(0, "INFO", "server"),
            "redis_b": redis(1, "INFO", "server"),
            "machine": platform.machine(),
            "platform": platform.platform(),
            "cpu_count": os.cpu_count(),
            "seconds_per_phase": seconds,
            "writers": writers,
            "target_rate": rate,
            "outage_seconds": min(30, seconds) if case == "B02" else None,
            "proxy_application_rtt_ms": relay.delay * 2000,
            "target": target,
            "hold_ms": hold_ms if case == "B04" else 0,
            "isolation": isolation if case == "B05" else None,
            "retention_hours": retention_hours,
            "retention_window_covered": case == "B03"
            and seconds >= retention_hours * 3600,
            "baseline": baseline_result,
            "extension": result,
            "relay_command_counts": dict(relay.counts),
            "measurement_limits": [
                "Proxy RTT is application-level delay, not packet RTT; pipeline validation also requires traffic capture.",
                "CPU ticks are sampled and may miss exited backend time.",
                "Client confirmation timing starts after commit returns; very fast ACKs can precede that point.",
                "No benchmark goal is auto-declared passed.",
            ],
        }
        Path(output).write_text(json.dumps(output_data, indent=2, default=str) + "\n")
    finally:
        relay.online = True
        relay.delay = old_delay


class _NoLimit:
    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

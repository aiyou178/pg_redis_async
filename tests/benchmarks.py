"""B01–B06 measured workloads on integration.py's disposable topology only.

The driver records observations and configuration, not success claims. A short
run cannot qualify retention equilibrium or the full hardware/RTT matrix.
"""

from collections import Counter

import contextlib
import concurrent.futures
import hashlib
import json
import os
import platform
import random
import subprocess
import shutil
import tempfile
import threading
import time
from pathlib import Path


class Samples:
    """Bounded uniform reservoir, including for a full 24-hour retention run."""

    def __init__(self, limit=65536):
        self.limit = limit
        self.count = 0
        self.values = []
        self.random = random.Random(0)

    def append(self, value):
        self.count += 1
        if len(self.values) < self.limit:
            self.values.append(value)
        else:
            slot = self.random.randrange(self.count)
            if slot < self.limit:
                self.values[slot] = value


def quantiles(values):
    ordered = sorted(values.values)
    result = {
        f"p{int(p * 100)}": ordered[min(len(ordered) - 1, int(len(ordered) * p))]
        if ordered
        else None
        for p in (0.5, 0.95, 0.99)
    }
    result.update(
        observations=values.count,
        sample_count=len(ordered),
        sampling="uniform reservoir, max 65536",
    )
    return result


@contextlib.contextmanager
def unextended_cluster(pg):
    """A second private postmaster with no preload/extension, never a user DSN."""
    import psycopg

    pg = Path(pg).resolve()
    root = Path(tempfile.mkdtemp(prefix="pgra-baseline-"))
    data = root / "pg"
    sock = root / "socket"
    sock.mkdir()
    started = False
    environment = os.environ.copy()
    # Exercise absolute binary paths even though integration.py prepends its
    # private PG directory to PATH for the other fixtures.
    environment["PATH"] = os.defpath

    def command(*args):
        subprocess.run(
            [str(v) for v in args],
            check=True,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            env=environment,
        )

    def dial(database="postgres", auto=True):
        return psycopg.connect(
            dbname=database,
            user="postgres",
            host=str(sock),
            port=5434,
            autocommit=auto,
            connect_timeout=3,
        )

    try:
        command(
            pg / "initdb",
            "-D",
            data,
            "-U",
            "postgres",
            "-A",
            "trust",
            "--no-locale",
            "-E",
            "UTF8",
        )
        with (data / "postgresql.conf").open("a") as f:
            f.write(
                f"\nlisten_addresses=''\nport=5434\nunix_socket_directories='{sock}'\nshared_preload_libraries=''\nmax_connections=220\n"
            )
        command(pg / "pg_ctl", "-D", data, "-l", root / "postgres.log", "-w", "start")
        started = True
        with dial() as admin:
            assert admin.execute("SHOW shared_preload_libraries").fetchone()[0] == ""
            assert not admin.execute(
                "SELECT EXISTS(SELECT FROM pg_extension WHERE extname='pg_redis_async')"
            ).fetchone()[0]
            yield dial, admin
    finally:
        if started:
            subprocess.run(
                [str(pg / "pg_ctl"), "-D", str(data), "-m", "immediate", "-w", "stop"],
                check=False,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                env=environment,
            )
        shutil.rmtree(root)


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
    healthy_link=None,
    healthy_rtt_ms=1.0,
    execution_mode="unspecified",
    wait_mode="compare",
    pg=None,
    payload_fingerprint=None,
):
    if seconds < 1 or rtt_ms < 0 or retention_hours not in (1, 24):
        raise ValueError("invalid benchmark duration/RTT/retention")
    writers = writers or {"B04": 100, "B06": 64}.get(case, 32)
    if not 1 <= writers <= (32 if case == "B01" else 100):
        raise ValueError("writer count outside the case limit")
    source_paths = [
        "Cargo.toml",
        "Cargo.lock",
        "rust-toolchain.toml",
        "pg_redis_async.control",
        ".cargo",
        ".github",
        ".gitattributes",
        ".gitignore",
        "src",
        "sql",
        "tests",
        "scripts",
        "docs",
        "README.md",
        "README.zh-CN.md",
        "CHANGELOG.md",
        "LICENSE",
    ]
    # Record the build/workload sources before measurement. Unrelated clean
    # filters must not make results depend on a writable checkout or extra tools.
    source_commit = subprocess.check_output(
        ["git", "rev-parse", "HEAD"], text=True
    ).strip()
    working_tree = subprocess.check_output(
        ["git", "status", "--porcelain", "--", *source_paths], text=True
    )

    def source_fingerprints():
        paths = subprocess.check_output(
            ["git", "ls-files", "-z", "--", *source_paths], text=True
        ).split("\0")
        return {
            path: hashlib.sha256(Path(path).read_bytes()).hexdigest()
            for path in paths
            if path and Path(path).is_file()
        }

    source_files = source_fingerprints()
    old_delay = relay.delay
    old_healthy_delay = healthy_link.delay if healthy_link else None
    lock = threading.Lock()
    observer = threading.Semaphore(8)
    hot = [f"bench_hot_{i}" for i in range(100)]
    target = "b" if case == "B01" else "a"
    rate = {"B02": 10000, "B03": 500, "B05": 200, "B06": 200}.get(case)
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
    if case == "B05" and healthy_link:
        healthy_link.delay = healthy_rtt_ms / 2000
    if case == "B05" and isolation == "slow_projection":
        c.execute(
            "SELECT redis_async.set_target_options('b','{\"projection_timeout_ms\":500,\"batch_keys\":1}')"
        )
        c.execute("""CREATE FUNCTION demo.bench_slow(k text,ctx jsonb) RETURNS jsonb LANGUAGE plpgsql STABLE SET search_path=pg_catalog AS $$BEGIN PERFORM pg_sleep(.1);RETURN demo.item_v1(k,ctx);END$$;
          SELECT redis_async.register_projector('bench_slow','v1','demo.bench_slow(text,jsonb)');
          SELECT redis_async.configure_projector_policy('bench_slow',ARRAY['postgres']::regrole[],ARRAY['b'],ARRAY['demo:']);
          SELECT redis_async.activate_projector('bench_slow','v1');""")

    def setup(database, dial=None):
        with (dial or connect)(database) as db:
            if database != "queue":
                db.execute(
                    "CREATE SCHEMA demo;CREATE TABLE demo.item(k text PRIMARY KEY,v text NOT NULL)"
                )
            db.execute(
                "INSERT INTO demo.item SELECT k,'initial' FROM unnest(%s::text[])k ON CONFLICT(k) DO NOTHING",
                (hot,),
            )

    phase_number = 0

    def phase(database, extended, polling=False, admin=None, dial=None, fault=True):
        nonlocal phase_number
        phase_id = phase_number
        phase_number += 1
        measure = admin or c
        phase_connect = dial or connect
        samples = {
            "dml_enqueue_ms": Samples(),
            "enqueue_statement_ms": Samples(),
            "commit_ms": Samples(),
            "client_commit_to_confirm_ms": Samples(),
            "ack_to_wait_return_ms": Samples(),
        }
        errors = Counter()
        wait_outcomes = Counter()
        applied_without_terminal_timestamp = 0
        error_samples = []
        time_series = []
        next_sample = time.monotonic()
        next_relations = time.monotonic()
        cpu_before = [redis(i, "INFO", "cpu") for i in range(2)]
        submitted = 0
        committed_after_window = 0
        max_storage = {"active": 0, "dirty": 0, "terminal": 0}
        max_waiters = 0
        wait_queries = 0
        cpu_ticks = {}
        initial_cpu = {}
        for (pid,) in measure.execute("SELECT pid FROM pg_stat_activity"):
            try:
                fields = Path(f"/proc/{pid}/stat").read_text().split(") ", 1)[1].split()
                initial_cpu[pid] = int(fields[11]) + int(fields[12])
            except (OSError, ValueError, IndexError):
                pass
        deadline = time.monotonic() + seconds
        wal_before = measure.execute("SELECT wal_bytes FROM pg_stat_wal").fetchone()[0]
        applied_before = (
            measure.execute(
                "SELECT coalesce(sum((limits->>'total_applied')::bigint),0) FROM redis_async.stats()"
            ).fetchone()[0]
            if extended
            else 0
        )
        stats_before = measure.execute(
            "SELECT to_jsonb(s) FROM pg_stat_database s WHERE datname=%s", (database,)
        ).fetchone()[0]

        def relations():
            return measure.execute(
                """SELECT jsonb_agg(jsonb_build_object(
                  'table',relname,'inserted',n_tup_ins,'updated',n_tup_upd,'deleted',n_tup_del,
                  'live_tuples_estimate',n_live_tup,'dead_tuples_estimate',n_dead_tup,
                  'autovacuum_count',autovacuum_count,'autoanalyze_count',autoanalyze_count,
                  'heap_bytes',pg_relation_size(relid),'index_bytes',pg_indexes_size(relid),
                  'total_bytes',pg_total_relation_size(relid))ORDER BY relname)
                FROM pg_stat_user_tables WHERE schemaname='redis_async'"""
            ).fetchone()[0]

        relations_before = relations() if extended else None
        stop = threading.Event()
        fan_in = (
            threading.Barrier(writers + 1, timeout=20)
            if extended and case == "B06"
            else None
        )
        polling_waiters = 0
        if fan_in:
            token = measure.execute(
                "SELECT redis_async.set_enabled(%s,false)::text", (target,)
            ).fetchone()[0]
            assert (
                measure.execute(
                    "SELECT (redis_async.wait_quiescent(%s,10000)).outcome", (token,)
                ).fetchone()[0]
                == "quiescent"
            )

        def slow_target():
            with connect() as db:
                while not stop.is_set():
                    if isolation == "slow_projection":
                        db.execute("SELECT redis_async.enqueue('b','bench_slow','one')")
                    else:
                        enqueue(db, "b", "one")
                    stop.wait(0.05)

        def work(index):
            nonlocal submitted, wait_queries, polling_waiters, committed_after_window
            nonlocal applied_without_terminal_timestamp
            counter = 0
            with phase_connect(database, auto=False) as db:
                while time.monotonic() < deadline:
                    started = time.monotonic()
                    shard = hot[index::writers] if case == "B02" else []
                    amount = len(shard) if case == "B02" else 1
                    enqueue_ms = 0.0
                    try:
                        key = f"bench_{phase_id}_{index}_{counter}"
                        if case == "B02":
                            db.execute(
                                "WITH locked AS MATERIALIZED (SELECT k FROM demo.item WHERE k=ANY(%s) ORDER BY k FOR UPDATE) UPDATE demo.item i SET v=%s FROM locked WHERE i.k=locked.k",
                                (shard, key),
                            )
                            enqueue_started = time.monotonic()
                            if extended:
                                db.execute(
                                    "SELECT redis_async.mark_dirty_batch('b','item',%s)",
                                    (shard,),
                                )
                            else:
                                db.execute("SELECT 1")
                            enqueue_ms = (time.monotonic() - enqueue_started) * 1000
                            ticket = None
                        else:
                            db.execute(
                                "INSERT INTO demo.item VALUES(%s,%s) ON CONFLICT(k) DO UPDATE SET v=excluded.v",
                                (key, key),
                            )
                            enqueue_started = time.monotonic()
                            ticket = enqueue(db, target, key) if extended else None
                            if not extended:
                                db.execute("SELECT 1")
                            enqueue_ms = (time.monotonic() - enqueue_started) * 1000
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
                            samples["enqueue_statement_ms"].append(enqueue_ms)
                            samples["commit_ms"].append(
                                (committed - commit_started) * 1000
                            )
                            if committed <= deadline:
                                submitted += amount
                            else:
                                committed_after_window += amount
                        if fan_in and counter == 0:
                            fan_in.wait()
                            if polling:
                                with lock:
                                    polling_waiters += 1
                        # Sample exact receipts, not sequence ranges. B06 observes
                        # every transaction; other cases sample 1/128 to limit load.
                        if (
                            extended
                            and ticket
                            and (case == "B06" or counter % 128 == 0)
                        ):
                            with observer if case != "B06" else _NoLimit():
                                if polling:
                                    until = time.monotonic() + 30
                                    outcome = "timeout"
                                    while time.monotonic() < until:
                                        with lock:
                                            wait_queries += 1
                                        state = db.execute(
                                            "SELECT status FROM redis_async.receipt_status(ARRAY[(%s,%s)::redis_async.receipt])",
                                            (target, ticket),
                                        ).fetchone()[0]
                                        db.commit()
                                        if state == "applied":
                                            outcome = "applied"
                                            break
                                        if state in ("dead", "retired", "unknown"):
                                            outcome = "terminal"
                                            break
                                        time.sleep(0.01)
                                else:
                                    with lock:
                                        wait_queries += 1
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
                                with lock:
                                    wait_outcomes[outcome] += 1
                                    if outcome == "applied" and not terminal:
                                        applied_without_terminal_timestamp += 1
                                    if outcome == "applied" and terminal:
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
                            code = getattr(error, "sqlstate", type(error).__name__)
                            errors[code] += 1
                            if len(error_samples) < 1000:
                                error_samples.append(
                                    {
                                        "writer": index,
                                        "code": code,
                                        "at_seconds": seconds
                                        - (deadline - time.monotonic()),
                                    }
                                )
                        if code in ("40P01", "40001", "55P03"):
                            stop.wait(0.01)
                            continue
                        break

        if extended and case in ("B02", "B05"):
            relay.online = case != "B02"
            relay.blackhole = case == "B05" and fault and isolation == "blackhole"
        slow = None
        if extended and case == "B05" and fault:
            slow = threading.Thread(target=slow_target)
            slow.start()
        try:
            with concurrent.futures.ThreadPoolExecutor(writers) as executor:
                futures = [executor.submit(work, i) for i in range(writers)]
                if fan_in:
                    fan_in.wait()
                    registered_until = time.monotonic() + 10
                    registered = 0
                    while time.monotonic() < registered_until:
                        registered = (
                            polling_waiters
                            if polling
                            else measure.execute(
                                "SELECT count(*) FROM pg_locks WHERE locktype='advisory' AND classid=1970651251::oid AND granted"
                            ).fetchone()[0]
                        )
                        if registered == writers:
                            break
                        time.sleep(0.001)
                    assert registered == writers, (
                        "fan-in workload never registered every waiter"
                    )
                    max_waiters = max(max_waiters, registered)
                    measure.execute(
                        "SELECT redis_async.set_enabled(%s,true)", (target,)
                    )
                while time.monotonic() < deadline:
                    if (
                        extended
                        and case == "B02"
                        and time.monotonic() >= deadline - seconds + 30
                    ):
                        relay.online = True
                    if extended:
                        max_waiters = max(
                            max_waiters,
                            measure.execute(
                                "SELECT count(*) FROM pg_locks WHERE locktype='advisory' AND classid=1970651251::oid AND granted"
                            ).fetchone()[0],
                        )
                        usage = measure.execute(
                            "SELECT redis_async.database_stats()"
                        ).fetchone()[0]
                        for name, value in (
                            ("active", usage["quota"]["active_rows"]),
                            ("terminal", usage["quota"]["reserved_terminal_rows"]),
                            ("dirty", usage["quota"]["dirty"]),
                        ):
                            max_storage[name] = max(max_storage[name], value)
                    if extended and time.monotonic() >= next_sample:
                        time_series.append(
                            {
                                "at_seconds": seconds - (deadline - time.monotonic()),
                                "applied": measure.execute(
                                    "SELECT coalesce(sum((limits->>'total_applied')::bigint),0) FROM redis_async.stats()"
                                ).fetchone()[0],
                                "cleaned": usage["quota"]["total_clean_deleted"],
                                "active": usage["quota"]["active_rows"],
                                "terminal": usage["quota"]["reserved_terminal_rows"],
                                "database_bytes": measure.execute(
                                    "SELECT pg_database_size(%s)", (database,)
                                ).fetchone()[0],
                                "wal_bytes": measure.execute(
                                    "SELECT wal_bytes FROM pg_stat_wal"
                                ).fetchone()[0],
                            }
                        )
                        if case == "B03" and time.monotonic() >= next_relations:
                            time_series[-1]["relations"] = relations()
                            next_relations = time.monotonic() + 30
                        next_sample = time.monotonic() + max(1, seconds / 4096)
                    # Sample private-cluster PG PIDs. Missing /proc is explicit
                    # (e.g. macOS); this is not an exact process-accounting tool.
                    for (pid,) in measure.execute("SELECT pid FROM pg_stat_activity"):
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
                applied_at_deadline = (
                    measure.execute(
                        "SELECT coalesce(sum((limits->>'total_applied')::bigint),0) FROM redis_async.stats()"
                    ).fetchone()[0]
                    if extended
                    else 0
                )
                window_elapsed = seconds - (deadline - time.monotonic())
                # Waiting writers can still be observing ACKs after the load
                # deadline. Include that join time in the backlog drain.
                drain = time.monotonic()
                for future in futures:
                    future.result()
        finally:
            stop.set()
            if slow:
                slow.join(10)
            relay.online = True
            relay.blackhole = False
        if extended:
            while (
                measure.execute(
                    "SELECT EXISTS(SELECT FROM redis_async.outbox_active WHERE state IN('pending','retry')) OR EXISTS(SELECT FROM redis_async.dirty_set WHERE state IN('pending','retry'))"
                ).fetchone()[0]
                and time.monotonic() - drain < 120
            ):
                time.sleep(0.02)
        drain_seconds = time.monotonic() - drain
        wal_after = measure.execute("SELECT wal_bytes FROM pg_stat_wal").fetchone()[0]
        convergence = None
        if extended and case == "B02":
            expected = measure.execute(
                "SELECT k,v FROM demo.item WHERE k=ANY(%s) ORDER BY k", (hot,)
            ).fetchall()
            actual = redis(
                1, "MGET", *(f"demo:{key}" for key, _ in expected)
            ).splitlines()
            convergence = {
                "keys": len(expected),
                "mismatches": [
                    key
                    for index, (key, value) in enumerate(expected)
                    if index >= len(actual) or actual[index] != value
                ],
                "returned_values": len(actual),
            }
        return {
            "wait_mode": "poll_10ms" if polling else "latch",
            "submitted": submitted,
            "committed_after_window": committed_after_window,
            "submitted_per_second": submitted / window_elapsed,
            "window_elapsed_seconds": window_elapsed,
            "applied_in_window": int(applied_at_deadline - applied_before),
            "applied_per_second": float(applied_at_deadline - applied_before)
            / window_elapsed,
            "latency_ms": {key: quantiles(values) for key, values in samples.items()},
            "errors": dict(errors),
            "wait_outcomes": dict(wait_outcomes),
            "applied_without_terminal_timestamp": applied_without_terminal_timestamp,
            "error_samples": error_samples,
            "time_series": time_series,
            "redis_cpu_before": cpu_before,
            "redis_cpu_after": [redis(i, "INFO", "cpu") for i in range(2)],
            "max_storage": max_storage,
            "max_registered_waiters": max_waiters,
            "client_wait_queries": wait_queries,
            "initial_fan_in": writers if fan_in else 0,
            "wal_bytes_including_drain": int(wal_after - wal_before),
            "sampled_pg_cpu_ticks": sum(
                max(0, ticks - initial_cpu.get(pid, 0))
                for pid, ticks in cpu_ticks.items()
            )
            if cpu_ticks
            else None,
            "clock_ticks_per_second": os.sysconf("SC_CLK_TCK"),
            "database_bytes": measure.execute(
                "SELECT pg_database_size(%s)", (database,)
            ).fetchone()[0],
            "database_stats_before": stats_before,
            "database_stats_after": measure.execute(
                "SELECT to_jsonb(s) FROM pg_stat_database s WHERE datname=%s",
                (database,),
            ).fetchone()[0],
            "relations_before": relations_before,
            "relations_after": relations() if extended else None,
            "drain_seconds": drain_seconds,
            "convergence": convergence,
            "remaining": measure.execute(
                "SELECT redis_async.database_stats()"
            ).fetchone()[0]
            if extended
            else None,
        }

    baseline_result = None
    try:
        if baseline:
            if pg is None:
                raise ValueError(
                    "benchmark baseline needs the resolved PostgreSQL bin directory"
                )
            with unextended_cluster(pg) as (dial, admin):
                setup("postgres", dial)
                baseline_result = phase("postgres", False, admin=admin, dial=dial)
        setup("queue")
        healthy_reference = phase("queue", True, fault=False) if case == "B05" else None
        result = phase("queue", True, polling=(case == "B06" and wait_mode == "poll"))
        polling_result = (
            phase("queue", True, polling=True)
            if case == "B06" and wait_mode == "compare"
            else None
        )
        output_data = {
            "case": case,
            "source_commit": source_commit,
            "working_tree": working_tree,
            "working_tree_scope": source_paths,
            "source_files_sha256": source_files,
            "source_commit_after": subprocess.check_output(
                ["git", "rev-parse", "HEAD"], text=True
            ).strip(),
            "working_tree_after": subprocess.check_output(
                ["git", "status", "--porcelain", "--", *source_paths], text=True
            ),
            "source_files_sha256_after": source_fingerprints(),
            "payload_fingerprint": payload_fingerprint,
            "postgres": c.execute("SHOW server_version").fetchone()[0],
            "redis_a": redis(0, "INFO", "server"),
            "redis_b": redis(1, "INFO", "server"),
            "machine": platform.machine(),
            "execution_mode": execution_mode,
            "linux_container": platform.system() == "Linux"
            and Path("/.dockerenv").exists(),
            "platform": platform.platform(),
            "cpu_count": os.cpu_count(),
            "seconds_per_phase": seconds,
            "writers": writers,
            "target_rate": rate,
            "outage_seconds": min(30, seconds) if case == "B02" else None,
            "proxy_application_rtt_ms": relay.delay * 2000,
            "healthy_target_application_rtt_ms": healthy_link.delay * 2000
            if healthy_link
            else None,
            "target": target,
            "hold_ms": hold_ms if case == "B04" else 0,
            "isolation": isolation if case == "B05" else None,
            "healthy_reference": healthy_reference,
            "declared_budgets": {
                "healthy_ack_p99_ms": 250,
                "healthy_ack_p99_degradation_ms": 200,
            }
            if case == "B05"
            else None,
            "retention_hours": retention_hours,
            "retention_window_covered": case == "B03"
            and seconds >= retention_hours * 3600,
            "baseline": baseline_result,
            "baseline_topology": "independent postmaster with empty shared_preload_libraries"
            if baseline
            else None,
            "extension": result,
            "polling_comparison": polling_result,
            "relay_command_counts": dict(relay.counts),
            "measurement_limits": [
                "Propagation delay is full duplex and non-serializing; it is application-level emulation, not kernel packet RTT.",
                "CPU ticks are sampled and may miss exited backend time.",
                "Client confirmation timing starts after commit returns; very fast ACKs can precede that point.",
                "Latency quantiles use bounded uniform reservoirs; exact observation/sample counts are included.",
                "Confirmation latency quantiles include applied waits only; wait_outcomes separately counts timeouts and terminal outcomes.",
                "Relation tuple counts are PostgreSQL statistics estimates; database_bytes also includes the benchmark's business table.",
                "No benchmark goal is auto-declared passed.",
            ],
        }
        Path(output).write_text(json.dumps(output_data, indent=2, default=str) + "\n")
    finally:
        relay.online = True
        relay.blackhole = False
        relay.delay = old_delay
        if healthy_link:
            healthy_link.delay = old_healthy_delay


class _NoLimit:
    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

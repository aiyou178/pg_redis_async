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
import tempfile
import threading
import time
from pathlib import Path
from benchmark_observers import Observers, admission_locks
from database import remove_fixture_tree


class Samples:
    """Keep memory bounded for long-running latency measurements."""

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
    data_parent = os.environ.get("PGRA_BENCH_DATA_DIR")
    # Keep the reference and workload WAL on the same storage. The socket and
    # small fixture files can remain on a Linux filesystem that supports chmod.
    data = (
        Path(tempfile.mkdtemp(prefix="pgra-baseline-data-", dir=data_parent))
        if data_parent
        else root / "pg"
    )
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
                f"\nlisten_addresses=''\nport=5434\nunix_socket_directories='{sock}'\nshared_preload_libraries=''\nmax_connections=220\ntrack_commit_timestamp=on\n"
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
        remove_fixture_tree(root)
        if data_parent:
            remove_fixture_tree(data)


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
    extension_first=False,
    offered_rate=None,
):
    if seconds < 1 or rtt_ms < 0 or retention_hours not in (1, 24):
        raise ValueError("invalid benchmark duration/RTT/retention")
    requested_seconds = seconds
    if case == "B03" and retention_hours == 24:
        seconds = min(seconds, 60)
    if writers is None:
        writers = {"B04": 100, "B06": 64}.get(case, 32)
    if not 1 <= writers <= (32 if case == "B01" else 100):
        raise ValueError("writer count outside the case limit")
    if offered_rate is not None and (case not in ("B02", "B03") or offered_rate < 1):
        raise ValueError("offered rate must be positive and is available for B02/B03")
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
    hot = [f"bench_hot_{i}" for i in range(100)]
    target = "b" if case in ("B01", "B02") else "a"
    target_rate = {"B02": 10000, "B03": 500, "B04": 150, "B05": 200, "B06": 200}.get(
        case
    )
    rate = offered_rate or target_rate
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

    def read_hot_values(keys):
        # redis-cli --raw renders nil as a blank line. Preserve its index even
        # when only the last few keys have been published during recovery.
        values = json.loads(
            redis(
                1,
                "EVAL",
                "return cjson.encode(redis.call('MGET',unpack(KEYS)))",
                str(len(keys)),
                *(f"demo:{key}" for key in keys),
            )
        )
        assert isinstance(values, list) and len(values) == len(keys)
        return values

    phase_number = 0

    def phase(
        database,
        extended,
        polling=False,
        admin=None,
        dial=None,
        fault=True,
        admission_only=False,
        debt=0,
        observe_debt=None,
    ):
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
            "writer_return_to_ack_record_ms": Samples(),
            "ack_to_wait_return_ms": Samples(),
            "visibility_to_return_lower_ms": Samples(),
            "visibility_to_return_upper_ms": Samples(),
            "fresh_visibility_to_return_upper_ms": Samples(),
            "fresh_commit_record_to_server_observation_ms": Samples(),
            "observer_lag_ms": Samples(),
            "server_enqueue_ms": Samples(),
            "arrival_lateness_ms": Samples(),
        }
        errors = Counter()
        error_samples = []
        time_series = []
        next_sample = time.monotonic()
        next_relations = time.monotonic()
        writer_locks = []
        next_lock_sample = time.monotonic()
        debt_progress = []
        intake_bins = Counter()
        release_started = released_by = None
        cpu_before = [redis(i, "INFO", "cpu") for i in range(2)]
        submitted = 0
        committed_after_window = 0
        scheduled = attempted = other_submitted = other_after = 0
        paired_samples = {}
        max_storage = {"active": 0, "dirty": 0, "terminal": 0}
        max_waiters = 0
        cpu_ticks = {}
        initial_cpu = {}
        for (pid,) in measure.execute("SELECT pid FROM pg_stat_activity"):
            try:
                fields = Path(f"/proc/{pid}/stat").read_text().split(") ", 1)[1].split()
                initial_cpu[pid] = int(fields[11]) + int(fields[12])
            except (OSError, ValueError, IndexError):
                pass
        duration = (
            min(seconds, 15)
            if admission_only
            else min(seconds, 60)
            if (not extended and case == "B03") or debt
            else seconds
        )
        deadline = float("inf")
        start_load = 0

        def targets():
            return (
                {
                    name: {
                        "applied": int(applied),
                        "backlog": int(active),
                        "batches": int(batches),
                        "metrics": metrics,
                    }
                    for name, applied, active, batches, metrics in measure.execute(
                        "SELECT target,total_applied,redis_async._quota_usage(target)->>'active_rows',total_batches,metrics FROM redis_async.runtime ORDER BY target"
                    )
                }
                if extended
                else {}
            )

        def counters():
            return (
                measure.execute("SELECT redis_async._shared_capacity()").fetchone()[0]
                if extended
                else {}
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
        ready = threading.Barrier(writers + 1, timeout=60)
        begin = threading.Event()
        fan_in = extended and case == "B06"
        # B05 samples 50 tickets/s. At its 250 ms budget, at least 13 waits
        # can overlap. Allow headroom for bursts and measure observer lag.
        observer_count = writers if fan_in else (32 if case == "B05" else 8)
        observed = (
            Observers(
                observer_count,
                phase_connect,
                database,
                target,
                polling,
                samples,
                lock,
            )
            if extended and case != "B02" and not admission_only
            else None
        )
        if fan_in or admission_only:
            token = measure.execute(
                "SELECT redis_async.set_enabled(%s,false)::text", (target,)
            ).fetchone()[0]
            assert (
                measure.execute(
                    "SELECT (redis_async.wait_quiescent(%s,10000)).outcome", (token,)
                ).fetchone()[0]
                == "quiescent"
            )
        if fan_in:
            for index in range(writers):
                observed.offer(
                    enqueue(measure, target, f"prime_{phase_id}_{index}"),
                    time.monotonic(),
                    time.time(),
                    prime=True,
                )
            until = time.monotonic() + 15
            while time.monotonic() < until:
                registered = (
                    observed.occupied if polling else counters()["receipt_subscribers"]
                )
                if registered == writers:
                    break
                time.sleep(0.001)
            assert registered == writers, ("initial waiters", registered, writers)
            max_waiters = registered

        def slow_target():
            nonlocal other_submitted, other_after
            if not begin.wait(60):
                raise TimeoutError("phase did not start")
            with connect() as db:
                while time.monotonic() < deadline and not stop.is_set():
                    if isolation == "slow_projection":
                        db.execute("SELECT redis_async.enqueue('b','bench_slow','one')")
                    else:
                        enqueue(db, "b", "one")
                    if time.monotonic() <= deadline:
                        other_submitted += 1
                    else:
                        other_after += 1
                    stop.wait(0.05)

        def work(index):
            nonlocal submitted, committed_after_window, scheduled, attempted
            counter = 0
            with phase_connect(database, auto=False) as db:
                if case == "B04":
                    db.execute("SET application_name='pgra-b04-writer'")
                    db.commit()
                ready.wait()
                if not begin.wait(60):
                    raise TimeoutError("phase did not start")
                shard_count = min(writers, 4)
                shard = hot[index % shard_count :: shard_count] if case == "B02" else []
                amount = len(shard) if shard else 1
                slot = index * amount
                step = writers * amount
                if rate:
                    # Account for the entire arrival schedule even if a writer
                    # is still blocked in COMMIT when the window ends.
                    with lock:
                        scheduled += len(range(slot, duration * rate, step)) * amount
                while time.monotonic() < deadline:
                    if rate:
                        due = start_load + slot / rate
                        if due >= deadline:
                            break
                        time.sleep(max(0, due - time.monotonic()))
                        now = time.monotonic()
                        if now >= deadline:
                            break
                        arrival_slot = (
                            slot + max(0, int((now - due) * rate / step)) * step
                        )
                        due = start_load + arrival_slot / rate
                        with lock:
                            samples["arrival_lateness_ms"].append((now - due) * 1000)
                        slot = arrival_slot + step
                    with lock:
                        attempted += amount
                    started = time.monotonic()
                    enqueue_ms = None
                    try:
                        key = f"bench_{phase_id}_{index}_{counter}"
                        if case == "B03":
                            key = f"retention_{index}_{counter % 128}"
                        if case == "B02":
                            capture = (
                                "redis_async.mark_dirty_batch('b','item',array_agg(k ORDER BY k))"
                                if extended
                                else "NULL"
                            )
                            updated = db.execute(
                                f"""WITH locked AS MATERIALIZED (SELECT k FROM demo.item WHERE k=ANY(%s) ORDER BY k FOR UPDATE),
                                changed AS (UPDATE demo.item i SET v=%s FROM locked WHERE i.k=locked.k RETURNING i.k)
                                SELECT count(*),{capture} FROM changed""",
                                (shard, key),
                            ).fetchone()[0]
                            assert updated == amount
                            ticket = None
                        elif case == "B01":
                            capture = (
                                "(redis_async.enqueue('b','item',k)).seq"
                                if extended
                                else "1::bigint"
                            )
                            value = db.execute(
                                f"""WITH changed AS (
                                INSERT INTO demo.item VALUES(%s,%s) ON CONFLICT(k) DO UPDATE SET v=excluded.v RETURNING k)
                                SELECT {capture} FROM changed""",
                                (key, key),
                            ).fetchone()[0]
                            ticket = value if extended else None
                        else:
                            db.execute(
                                "INSERT INTO demo.item VALUES(%s,%s) ON CONFLICT(k) DO UPDATE SET v=excluded.v",
                                (key, key),
                            )
                            enqueue_started = time.monotonic()
                            ticket = None
                            if case == "B04":
                                statement = (
                                    "(redis_async.enqueue(%s,'item',%s)).seq"
                                    if extended
                                    else "1::bigint"
                                )
                                server_ms, ticket = db.execute(
                                    f"""WITH started AS MATERIALIZED (SELECT clock_timestamp() at),
                                    finished AS MATERIALIZED (SELECT at,{statement} AS seq FROM started)
                                    SELECT extract(epoch FROM clock_timestamp()-at)*1000,seq FROM finished""",
                                    (target, key) if extended else None,
                                ).fetchone()
                                if not extended:
                                    ticket = None
                            elif extended:
                                ticket = enqueue(db, target, key)
                            else:
                                db.execute("SELECT 1")
                            enqueue_ms = (time.monotonic() - enqueue_started) * 1000
                        dml_finished = time.monotonic()
                        if case == "B04":
                            time.sleep(hold_ms / 1000)
                        commit_started = time.monotonic()
                        db.commit()
                        committed = time.monotonic()
                        committed_wall = time.time()
                        with lock:
                            if case == "B04":
                                samples["server_enqueue_ms"].append(float(server_ms))
                                if len(paired_samples) < 65536:
                                    paired_samples[f"{index}/{arrival_slot}"] = [
                                        float(server_ms),
                                        enqueue_ms,
                                        counter == 0,
                                    ]
                            samples["dml_enqueue_ms"].append(
                                (dml_finished - started) * 1000
                            )
                            if enqueue_ms is not None:
                                samples["enqueue_statement_ms"].append(enqueue_ms)
                            samples["commit_ms"].append(
                                (committed - commit_started) * 1000
                            )
                            if committed <= deadline:
                                submitted += amount
                                if debt:
                                    intake_bins[int(committed_wall * 50) * 20] += amount
                            else:
                                committed_after_window += amount
                        stride = {"B06": 1, "B05": 4}.get(case, 128)
                        if (
                            observed
                            and ticket
                            and committed <= deadline
                            and (counter + index * 17) % stride == 0
                        ):
                            observed.offer(ticket, committed, committed_wall)
                        counter += 1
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
                                        "at_seconds": time.monotonic() - start_load,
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
        link_up = first_progress = None
        hot_progress = {key: 0 for key in hot}
        last_values = {}
        next_hot_sample = 0
        try:
            with concurrent.futures.ThreadPoolExecutor(writers + 1) as executor:
                futures = [executor.submit(work, i) for i in range(writers)]
                ready.wait()
                if extended and case == "B05" and fault:
                    slow = executor.submit(slow_target)
                if fan_in:
                    measure.execute(
                        "SELECT redis_async.set_enabled(%s,true)", (target,)
                    )
                before = targets()
                before_waits = counters()
                commands_before = dict(relay.counts)
                slru_before = measure.execute(
                    "SELECT jsonb_agg(to_jsonb(s)) FROM pg_stat_slru s"
                ).fetchone()[0]
                for (pid,) in measure.execute("SELECT pid FROM pg_stat_activity"):
                    try:
                        fields = (
                            Path(f"/proc/{pid}/stat")
                            .read_text()
                            .split(") ", 1)[1]
                            .split()
                        )
                        initial_cpu[pid] = int(fields[11]) + int(fields[12])
                    except (OSError, ValueError, IndexError):
                        pass
                if debt:
                    cleaned_before = measure.execute(
                        "SELECT (redis_async._quota_usage('')->>'total_clean_deleted')::bigint"
                    ).fetchone()[0]
                if observe_debt:
                    observe_debt("before_release")
                wal_before = measure.execute(
                    "SELECT pg_current_wal_insert_lsn()::text"
                ).fetchone()[0]
                start_load = time.monotonic()
                deadline = start_load + duration
                begin.set()
                if debt:
                    release_started = time.time()
                    measure.execute(
                        "SELECT redis_async.set_retention(%s,'7 days')", (retain,)
                    )
                    released_by = time.time()
                while time.monotonic() < deadline:
                    if case == "B04" and time.monotonic() >= next_lock_sample:
                        writer_locks.append(
                            {
                                "at_seconds": time.monotonic() - start_load,
                                **admission_locks(measure),
                            }
                        )
                        next_lock_sample = time.monotonic() + max(1, duration / 4096)
                    if (
                        extended
                        and case == "B02"
                        and link_up is None
                        and time.monotonic() >= start_load + 30
                    ):
                        link_up = time.monotonic()
                        relay.watch_after = link_up
                        relay.first_success = None
                        relay.online = True
                    if extended and link_up and time.monotonic() >= next_hot_sample:
                        values = read_hot_values(hot)
                        for key, value in zip(hot, values):
                            if value and last_values.get(key) != value:
                                hot_progress[key] += 1
                                last_values[key] = value
                                if first_progress is None:
                                    first_progress = time.monotonic()
                        next_hot_sample = time.monotonic() + 1
                    if extended:
                        max_waiters = max(
                            max_waiters,
                            observed.occupied if observed else 0,
                        )
                        read_started = time.time()
                        usage = measure.execute(
                            "SELECT redis_async.database_stats()"
                        ).fetchone()[0]
                        if debt and (
                            not debt_progress or debt_progress[-1]["removed"] < debt
                        ):
                            debt_progress.append(
                                {
                                    "from": read_started,
                                    "by": time.time(),
                                    "removed": usage["quota"]["total_clean_deleted"]
                                    - cleaned_before,
                                }
                            )
                        for name, value in (
                            ("active", usage["quota"]["active_rows"]),
                            ("terminal", usage["quota"]["reserved_terminal_rows"]),
                            ("dirty", usage["quota"]["dirty"]),
                        ):
                            max_storage[name] = max(max_storage[name], value)
                    if extended and time.monotonic() >= next_sample:
                        time_series.append(
                            {
                                "at_seconds": time.monotonic() - start_load,
                                "targets": targets(),
                                "occupied_waiters": observed.occupied
                                if observed
                                else 0,
                                "wait_counters": counters(),
                                "backend_waits": measure.execute(
                                    "SELECT jsonb_object_agg(event,n) FROM (SELECT coalesce(wait_event,'running') event,count(*) n FROM pg_stat_activity WHERE datname=current_database() GROUP BY 1)s"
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
                            if duration >= 3600:
                                with Path(str(output) + ".progress.jsonl").open(
                                    "a"
                                ) as stream:
                                    stream.write(
                                        json.dumps(time_series[-1], default=str) + "\n"
                                    )
                        next_sample = time.monotonic() + max(1, duration / 4096)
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
                    time.sleep(min(0.1, max(0, deadline - time.monotonic())))
                end_targets = targets()
                window_elapsed = time.monotonic() - start_load
                end_waits = counters()
                cpu_end = sum(
                    max(0, ticks - initial_cpu.get(pid, 0))
                    for pid, ticks in cpu_ticks.items()
                )
                commands_end = dict(relay.counts)
                steady_wal = int(
                    measure.execute(
                        "SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),%s)",
                        (wal_before,),
                    ).fetchone()[0]
                )
                # Waiting writers can still be observing ACKs after the load
                # deadline. Include that join time in the backlog drain.
                drain = time.monotonic()
                if observe_debt:
                    observe_debt("after_deadline")
                for future in futures:
                    future.result()
                if slow:
                    slow.result()
        finally:
            stop.set()
            begin.set()
            relay.online = True
            relay.blackhole = False
            if observed:
                observed.close()
        admission_drain = None
        if admission_only:
            backlog = targets()[target]["backlog"]
            drain = time.monotonic()
            measure.execute("SELECT redis_async.set_enabled(%s,true)", (target,))
            admission_drain = {"committed_backlog": backlog}
        if extended:
            while (
                measure.execute(
                    "SELECT EXISTS(SELECT FROM redis_async.outbox_active WHERE state IN('pending','retry')) OR EXISTS(SELECT FROM redis_async.dirty_set WHERE state IN('pending','retry'))"
                ).fetchone()[0]
                and time.monotonic() - drain < 120
            ):
                time.sleep(0.02)
        drain_seconds = time.monotonic() - drain
        if admission_drain:
            admission_drain["drained_keys_per_second"] = (
                backlog - targets()[target]["backlog"]
            ) / drain_seconds
        wal_after = measure.execute(
            "SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),%s)", (wal_before,)
        ).fetchone()[0]
        convergence = None
        if extended and case == "B02":
            expected = measure.execute(
                "SELECT k,v FROM demo.item WHERE k=ANY(%s) ORDER BY k", (hot,)
            ).fetchall()
            actual = read_hot_values([key for key, _ in expected])
            convergence = {
                "keys": len(expected),
                "mismatches": [
                    key
                    for index, (key, value) in enumerate(expected)
                    if actual[index] != value
                ],
                "returned_values": sum(isinstance(value, str) for value in actual),
                "distinct_values_seen_per_key_during_recovery": hot_progress,
                "link_up_seconds": link_up - start_load if link_up else None,
                "first_observed_application_after_link_seconds": first_progress
                - link_up
                if first_progress
                else None,
                "first_successful_redis_reply_after_link_seconds": relay.first_success
                - link_up
                if relay.first_success and link_up
                else None,
                "convergence_checked_after_link_seconds": time.monotonic() - link_up
                if link_up
                else None,
            }
        per_target = {
            name: {
                "submitted": submitted if name == target else other_submitted,
                "applied": end_targets[name]["applied"] - state["applied"],
                "backlog_start": state["backlog"],
                "backlog_end": end_targets[name]["backlog"],
                "batches": end_targets[name]["batches"] - state["batches"],
            }
            for name, state in before.items()
        }
        completed = per_target.get(target, {}).get("applied", 0)
        outcomes = dict(observed.outcomes) if observed else {}
        return {
            "wait_mode": "poll_10ms" if polling else "latch",
            "submitted": submitted,
            "committed_after_window": committed_after_window,
            "submitted_per_second": submitted / window_elapsed,
            "window_elapsed_seconds": window_elapsed,
            "per_target": per_target,
            "applied_in_window": completed,
            "applied_per_second": completed / window_elapsed,
            "offered": scheduled if rate else attempted,
            "attempted": attempted,
            "missed_arrivals": scheduled - attempted if rate else 0,
            "sibling_committed_after_window": other_after,
            "deadline_snapshot_lag_ms": (window_elapsed - duration) * 1000,
            "admission_drain": admission_drain,
            "injected_debt": debt,
            "debt_overlap": {
                "release_from_unix_s": release_started,
                "release_by_unix_s": released_by,
                "removed_observations_unix_s": debt_progress,
                "writer_commits_by_20ms_unix_ms": dict(intake_bins),
            }
            if debt
            else None,
            "commands_in_window": dict(
                Counter(commands_end) - Counter(commands_before)
            ),
            "steady_wal_bytes": steady_wal,
            "steady_wal_bytes_per_key": steady_wal / completed if completed else None,
            "slru_before": slru_before,
            "slru_after": measure.execute(
                "SELECT jsonb_agg(to_jsonb(s)) FROM pg_stat_slru s"
            ).fetchone()[0],
            "paired_samples": paired_samples,
            "receipt_counter_delta": dict(Counter(end_waits) - Counter(before_waits)),
            "latency_ms": {key: quantiles(values) for key, values in samples.items()},
            "errors": dict(errors),
            "wait_outcomes": outcomes,
            "applied_without_terminal_timestamp": observed.missing if observed else 0,
            "observer_queue_full": observed.dropped if observed else 0,
            "observer_slots": observer_count if observed else 0,
            "unsampled_commits": submitted - sum(outcomes.values())
            if case != "B02"
            else None,
            "commit_record_precedes_observer_start": observed.already
            if observed
            else 0,
            "error_samples": error_samples,
            "writer_lock_samples": writer_locks,
            "time_series": time_series,
            "redis_cpu_before": cpu_before,
            "redis_cpu_after": [redis(i, "INFO", "cpu") for i in range(2)],
            "max_storage": max_storage,
            "max_registered_waiters": max_waiters,
            "client_wait_queries": observed.queries if observed else 0,
            "initial_fan_in": writers if fan_in else 0,
            "wal_bytes_including_drain": int(wal_after),
            "sampled_pg_cpu_ticks": cpu_end if cpu_ticks else None,
            "pg_ticks_per_completed_wait": cpu_end / outcomes["applied"]
            if cpu_ticks and outcomes.get("applied")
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

    def run_baseline():
        if not baseline:
            return None
        if pg is None:
            raise ValueError(
                "benchmark baseline needs the resolved PostgreSQL bin directory"
            )
        with unextended_cluster(pg) as (dial, admin):
            setup("postgres", dial)
            return phase("postgres", False, admin=admin, dial=dial)

    try:
        baseline_result = None if extension_first else run_baseline()
        setup("queue")
        healthy_reference = None
        if case == "B05" and not extension_first:
            healthy_reference = phase("queue", True, fault=False)
        result = phase("queue", True, polling=(case == "B06" and wait_mode == "poll"))
        if case == "B05" and extension_first:
            healthy_reference = phase("queue", True, fault=False)
        if extension_first:
            baseline_result = run_baseline()
        admission = phase("queue", True, admission_only=True) if case == "B01" else None
        retention = None
        if case == "B03":
            from benchmark_retention import cleanup_experiment

            retention = cleanup_experiment(
                c,
                retain,
                lambda debt, observe=None: phase(
                    "queue", True, debt=debt, observe_debt=observe
                ),
            )
        paired = by_connection_use = None
        if case == "B04" and baseline_result:
            base_samples = baseline_result.pop("paired_samples")
            ext_samples = result.pop("paired_samples")
            paired = {}
            by_connection_use = {k: {} for k in ("first", "reused", "mixed")}
            for pos, metric in enumerate(("server_ms", "client_ms")):
                delta = Samples()
                cohorts = {k: Samples() for k in by_connection_use}
                for key, ext in ext_samples.items():
                    base = base_samples.get(key)
                    if base is None:
                        continue
                    diff = ext[pos] - base[pos]
                    delta.append(diff)
                    # Match the first successful call on both connections,
                    # reused connections on both, or mismatched histories.
                    if ext[2] != base[2]:
                        cohort = "mixed"
                    else:
                        cohort = "first" if ext[2] else "reused"
                    cohorts[cohort].append(diff)
                paired[metric] = quantiles(delta)
                for name, samples in cohorts.items():
                    by_connection_use[name][metric] = quantiles(samples)
        window_covered = (
            case == "B03"
            and retention_hours == 1
            and seconds >= 3600
            and result["window_elapsed_seconds"] >= 3600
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
            "requested_seconds_per_phase": requested_seconds,
            "seconds_per_phase": seconds,
            "writers": writers,
            "target_rate": target_rate,
            "offered_rate": rate,
            "outage_seconds": min(30, seconds) if case == "B02" else None,
            "proxy_application_rtt_ms": relay.delay * 2000,
            "healthy_target_application_rtt_ms": healthy_link.delay * 2000
            if healthy_link
            else None,
            "target": target,
            "hold_ms": hold_ms if case == "B04" else 0,
            "isolation": isolation if case == "B05" else None,
            "healthy_reference": healthy_reference,
            "healthy_reference_first": not extension_first if case == "B05" else None,
            "declared_budgets": {
                "healthy_ack_p99_ms": 250,
                "healthy_ack_p99_degradation_ms": 200,
            }
            if case == "B05"
            else None,
            "retention_hours": retention_hours,
            "retention_measurement": (
                "natural_window_and_seeded_debt" if window_covered else "seeded_debt"
            )
            if case == "B03"
            else None,
            "retention_window_covered": window_covered,
            "baseline": baseline_result,
            "baseline_topology": "independent postmaster with empty shared_preload_libraries"
            if baseline
            else None,
            "extension": result,
            "paused_admission_and_drain": admission,
            "retention_experiment": retention,
            "extension_first": extension_first,
            "paired_by_writer_and_scheduled_arrival": paired,
            "paired_by_connection_use": by_connection_use,
            "relay_command_counts": dict(relay.counts),
            "measurement_limits": [
                "Propagation delay is full duplex and non-serializing; it is application-level emulation, not kernel packet RTT.",
                "CPU ticks are sampled and may miss exited backend time.",
                "Client confirmation timing starts after commit returns; very fast ACKs can precede that point.",
                "Writer return to ACK commit record uses both VM wall-clock timestamps independently of when the observer starts. The commit record precedes visibility.",
                "Latency quantiles use bounded uniform reservoirs; exact observation/sample counts are included.",
                "Confirmation latency quantiles include applied waits only; wait_outcomes separately counts timeouts and terminal outcomes.",
                "Relation tuple counts are PostgreSQL statistics estimates; database_bytes also includes the benchmark's business table.",
                "Visibility lies between the ACK transaction's commit record timestamp and the server clock read after the successful exact status query. Both bounds use the same VM wall clock as client return.",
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

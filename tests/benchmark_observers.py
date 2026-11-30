from collections import Counter
import concurrent.futures
import queue
import threading
import time


def admission_locks(db):
    # Include ungranted transaction/tuple locks even when PostgreSQL cannot name
    # their relation. A granted lock on an FK relation alone is not a blockage.
    return db.execute(
        """WITH writers AS MATERIALIZED (
             SELECT pid,state,wait_event_type,wait_event FROM pg_stat_activity
              WHERE datname=current_database() AND application_name='pgra-b04-writer'
                AND state IN ('active','idle in transaction')),
           waits AS (
             SELECT state,wait_event_type,wait_event,count(*) AS writers
               FROM writers GROUP BY state,wait_event_type,wait_event),
           locks AS (
             SELECT w.state,l.locktype,l.mode,l.granted,c.relname,count(*) AS locks
               FROM pg_locks l JOIN writers w USING(pid)
               LEFT JOIN pg_class c ON l.relation=c.oid
               LEFT JOIN pg_namespace n ON n.oid=c.relnamespace
              WHERE NOT l.granted OR (n.nspname='redis_async' AND
                    c.relname IN ('target','projector','policy','projector_version'))
              GROUP BY w.state,l.locktype,l.mode,l.granted,c.relname)
           SELECT jsonb_build_object('waits',coalesce((SELECT jsonb_agg(w) FROM waits w),'[]'),
                                     'locks',coalesce((SELECT jsonb_agg(l) FROM locks l),'[]'))"""
    ).fetchone()[0]


class Observers:
    def __init__(self, count, dial, database, target, poll, samples, lock):
        self.queue = queue.Queue(maxsize=count * 4)
        self.pool = concurrent.futures.ThreadPoolExecutor(count)
        self.ready = threading.Barrier(count + 1, timeout=30)
        self.count = count
        self.occupied = self.queries = self.dropped = self.missing = self.already = 0
        self.outcomes = Counter()
        self.lock = lock
        self.futures = [
            self.pool.submit(self.observe, dial, database, target, poll, samples)
            for _ in range(count)
        ]
        self.ready.wait()

    def offer(self, ticket, committed, committed_wall, prime=False):
        try:
            self.queue.put_nowait((ticket, committed, committed_wall, prime))
        except queue.Full:
            with self.lock:
                self.dropped += 1

    def observe(self, dial, database, target, poll, samples):
        with dial(database) as db:
            self.ready.wait()
            while (entry := self.queue.get()) is not None:
                ticket, committed, committed_wall, prime = entry
                start = time.monotonic()
                started_wall = time.time()
                with self.lock:
                    self.occupied += 1
                queries = 0
                try:
                    if poll:
                        outcome = "timeout"
                        while time.monotonic() - start < 30:
                            queries += 1
                            state, visible_by = db.execute(
                                """WITH r AS MATERIALIZED (SELECT status FROM redis_async.receipt_status(ARRAY[(%s,%s)::redis_async.receipt]))
                                SELECT status,clock_timestamp() FROM r""",
                                (target, ticket),
                            ).fetchone()
                            if state != "pending":
                                outcome = (
                                    "applied" if state == "applied" else "terminal"
                                )
                                break
                            time.sleep(0.010)
                    else:
                        queries = 1
                        outcome, visible_by = db.execute(
                            """WITH r AS MATERIALIZED (SELECT (redis_async.wait_synced(ARRAY[(%s,%s)::redis_async.receipt],30000)).outcome)
                            SELECT outcome,clock_timestamp() FROM r""",
                            (target, ticket),
                        ).fetchone()
                    arrived = time.time()
                    confirmed = time.monotonic()
                    row = (
                        db.execute(
                            "SELECT terminal_at,pg_xact_commit_timestamp(xmin) FROM redis_async.receipt_terminal WHERE target=%s AND seq=%s",
                            (target, ticket),
                        ).fetchone()
                        if outcome == "applied"
                        else None
                    )
                    if not prime:
                        with self.lock:
                            self.outcomes[outcome] += 1
                            self.queries += queries
                            samples["observer_lag_ms"].append(
                                (start - committed) * 1000
                            )
                            if outcome == "applied":
                                samples["client_commit_to_confirm_ms"].append(
                                    (confirmed - committed) * 1000
                                )
                                if row and row[1]:
                                    samples["writer_return_to_ack_record_ms"].append(
                                        (row[1].timestamp() - committed_wall) * 1000
                                    )
                                    samples["ack_to_wait_return_ms"].append(
                                        (arrived - row[0].timestamp()) * 1000
                                    )
                                    samples["visibility_to_return_lower_ms"].append(
                                        (arrived - visible_by.timestamp()) * 1000
                                    )
                                    samples["visibility_to_return_upper_ms"].append(
                                        (arrived - row[1].timestamp()) * 1000
                                    )
                                    if row[1].timestamp() >= started_wall:
                                        samples[
                                            "fresh_visibility_to_return_upper_ms"
                                        ].append((arrived - row[1].timestamp()) * 1000)
                                        samples[
                                            "fresh_commit_record_to_server_observation_ms"
                                        ].append(
                                            (visible_by - row[1]).total_seconds() * 1000
                                        )
                                    else:
                                        self.already += 1
                                else:
                                    self.missing += 1
                finally:
                    with self.lock:
                        self.occupied -= 1

    def close(self):
        for _ in range(self.count):
            while True:
                if all(future.done() for future in self.futures):
                    break
                try:
                    self.queue.put(None, timeout=0.1)
                    break
                except queue.Full:
                    continue
        self.pool.shutdown()
        for future in self.futures:
            future.result()

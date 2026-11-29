# pg_redis_async Design, Performance, and Flaw Review Specification

Status: **Architecture & Code Review Specification** (reviewed against branch `codex/target-pooling-retention`, HEAD `71d7553`, version `0.0.2` unreleased).  
Date: 2026-11-28.  
Scope: Complete audit of the current `pg_redis_async` design ([docs/design/pg_redis_async.md](design/pg_redis_async.md)), SQL schema and state machine ([sql/](../sql)), native PostgreSQL background worker and Redis runtime ([src/](../src)), packaging ([scripts/](../scripts)), and acceptance requirements ([docs/acceptance.md](acceptance.md)), followed by concrete remediation specifications.

---

## 1. Executive Summary

`pg_redis_async` establishes a sound conceptual foundation for transactional dirty-cache maintenance inside PostgreSQL: same-transaction logged outbox persistence with savepoint accuracy, latest-state SQL projection decoupling business commits from Redis network latency, explicit per-target routing without implicit fallbacks, monotonic session fencing against late writes, and honest `unknown` receipt semantics instead of sequence-watermark inference.

However, a line-by-line review of the `0.0.2` implementation reveals **critical structural performance ceilings, correctness/liveness defects, and a core mismatch with typical Redis cache deployments**. As implemented today, the extension cannot sustain moderate production write rates or survive several common operational failures without aborting primary PostgreSQL business transactions or wedging keys.

### Summary of Blocking Findings

| Severity | ID | Category | Core Issue |
| --- | --- | --- | --- |
| **P0** | [F-01](#f-01-dead-letter-head-of-line-deadlock-across-projector-revisions) | Liveness | A `dead` row at revision `R` permanently blocks all newer revisions `R+1` for the same `(target, projector, logical_key)` in `_take()`. |
| **P0** | [F-02](#f-02-16-bucket-quota-contention-aborts-writers-and-drops-sender-acks) | Concurrency / Safety | The 16-bucket `budget` row-locking model aborts the 17th concurrent writer with `53000`, causes `150ms` `lock_timeout` ack drops in the sender when any business tx stays open, and permits AB-BA deadlocks across `_finish`/`_clean`/`replay_dead_letter`/`configure_limits`. |
| **P0** | [F-03](#f-03-hard-mathematical-throughput-and-retention-walls) | Performance / Capacity | Three compounding walls cap sustained load: **3.03 tickets/s/target** (**12.14/s DB-wide**) at default 24h retention before `53000` write failures; **100 rows/s DB-wide** cleanup ceiling; **~83 keys/s/target** delivery ceiling due to 1-key-per-RTT `_take()` and 12ms forced loop sleeps. |
| **P0** | [F-04](#f-04-silent-swallowing-of-sender-spi-transaction-aborts) | Correctness | `worker.rs::write()` discards transaction failure outcomes across `_result`, `_net`, `_seal`, and `_secret`, causing zero-backoff retry storms, repeated redelivery, and lost credential-rotation generation bumps. |
| **P1** | [F-05](#f-05-standby-worker-forklog-storm-and-silent-allowlist-wipeout) | Lifecycle / Stability | Launcher ignores `pg_is_in_recovery()` and respawns a sender every 1s per allowlisted DB on every hot standby forever (logging 1 warning/s/DB because `warn_limited` is `thread_local`); `names()` wipes ALL active senders silently if any allowlist entry exceeds 63 bytes or 64 entries. |
| **P1** | [F-06](#f-06-error-misclassification-dead-letters-healthy-queues) | Fault Isolation | `delivery::classify()` maps any unrecognized RESP error code (including Redis 6.x Lua-wrapped `OOM`/`READONLY`/`NOPERM`/`MISCONF` under `ERR`, `ERR max number of clients`, proxy errors, and `CROSSSLOT`) to `Failure::Event`, keeping the broken pool open and dead-lettering healthy tickets. |
| **P1** | [F-07](#f-07-single-thread-tokio-starvation-and-bb8-pooling-defects) | Performance / Reliability | `current_thread` Tokio is frozen during SPI calls and `wait_latch(250ms)`, giving idle `bb8` refills a 0.4% duty cycle that times out on >10ms RTT networks; `bb8` provides zero concurrency (1 in-flight task/target) while adding a redundant `EVAL check_fence` RTT per key and failing hostname refills with `dns_pending`. |
| **P1** | [F-08](#f-08-control-plane-un-sealing-and-upgrade-deadlocks) | Operations | `set_target_pool`, `rotate_target_security`, `_secret`, and repeated stop/pause increment `generation` on already-paused targets, un-sealing them; removing a DB from allowlist before `request_worker_stop` deadlocks sealing; `utility.rs` blocks `ALTER EXTENSION` if even one `dead` row remains. |
| **P1** | [F-09](#f-09-projection-sandbox-timeout-leak-and-opaque-diagnostics) | Security / Safety | `projection()` never sets `READ ONLY`; `enable_timeout_after(STATEMENT_TIMEOUT, 100)` lacks a `Drop` guard; all 7 failure modes collapse into `projection_invalid`; `pg_get_functiondef` SHA-256 breaks across PG major upgrades and `pg_dump`/`pg_restore`. |
| **P1** | [F-10](#f-10-cache-redis-and-cloud-deployment-blockers) | Usability / Architecture | Unconditional `CONFIG GET maxmemory-policy` breaks managed/hardened Redis; rejecting `allkeys-lru`/`allkeys-lfu` and halting on ephemeral Redis restart conflicts with dirty-cache Redis deployments; `credentials_file` rejects `0400` and symlinks (breaking Kubernetes Secrets); no mTLS or 1-arg `AUTH`. |
| **P2** | [F-11](#f-11-oversubscribed-5s-rotation-thrashing) – [F-14](#f-14-specification-vs-implementation-drift) | Operations / Security / Spec | 5s `SIGTERM` worker thrashing; `receipt_status` existence oracle and `SESSION_USER` wrapper breakage; sparse observability and hardcoded limits; multiple spec-vs-code divergences. |

---

## 2. Architecture & Design Review

### 2.1 What the Current Design Gets Right

1. **Atomic outbox & savepoint fidelity**: Recording dirty work in a logged table inside the business transaction and maintaining a backend-local subtransaction stack (`src/lib.rs:121-191`) ensures rolled-back transactions and savepoints never leak work or tickets.
2. **Explicit target isolation and no implicit fallback**: Refusing default hosts, silent redirects, and cross-target fallbacks (`sql/api.sql:3-47`, `sql/storage.sql:52-80`) eliminates an entire class of split-cache bugs.
3. **Session fencing model**: Persisting a monotonically increasing epoch in PostgreSQL (`_epoch`), installing it atomically in Redis (`src/install.lua`), and verifying it atomically inside every write script (`src/apply.lua:1`) directly addresses delayed/reordered network writes without trusting TCP teardown.
4. **Honest receipt semantics**: Keeping `outbox_active` separate from narrow `receipt_terminal`, querying both in a single `READ COMMITTED` statement (`sql/api.sql:683-724`), and refusing to extrapolate `applied` or `expired` from sequence watermarks prevents false-positive sync barriers.
5. **Non-intrusive deployment footprint**: Running inside native PostgreSQL background workers without requiring `pgmq`, `pg_cron`, or an external Python/Go/Rust daemon simplifies topology for small-to-medium installations.

### 2.2 Fundamental Architectural Tensions

#### Tension A: Dirty-Cache Maintenance vs. Mandatory Per-Event Audited Receipts

`README.md` positions `pg_redis_async` primarily to **reduce dirty-cache maintenance in application code** via database triggers or write paths. In real dirty-cache workloads:

- Most writes fire from `AFTER INSERT/UPDATE/DELETE` triggers where **no caller ever calls `wait_synced()`**; callers only require fast asynchronous convergence to the latest state.
- Hot rows are updated repeatedly, and primary OLTP writes must **never fail** merely because an auxiliary cache is temporarily down or because 24-hour receipt history hit a row cap.

Yet the current design forces **every single enqueue** into an audited, non-deduplicating, 24-hour-retained ticket lifecycle:

- Every update appends a new `outbox_active` row and reserves a `receipt_terminal` slot (`reserved = active + applied + retired`, `sql/storage.sql:222`).
- When either `outbox_active` OR `receipt_terminal` hits its static cap, `enqueue()` raises `ERROR 53000` (`sql/api.sql:500`), **aborting the primary PostgreSQL business transaction**.
- There is no dirty-set/coalescing mode (`INSERT ... ON CONFLICT DO UPDATE` without per-write receipts) and no degraded overflow mode (such as evicting old `applied` receipts or marking a target for resync).

#### Tension B: Cache-Redis Reality vs. Persistent Keyspace Fence Assumptions

Production Redis caches commonly use:

- `maxmemory-policy allkeys-lru` or `allkeys-lfu` (evicting cold keys even when stored without TTL),
- ephemeral memory without RDB/AOF persistence, and
- managed cloud Redis (ElastiCache, Memorystore, Azure Cache, ApsaraDB) or hardened instances where `CONFIG` is disabled.

`pg_redis_async` assumes the opposite on all three fronts (`src/delivery.rs:377-405`, `src/install.lua`):

- Every physical socket unconditionally runs `CONFIG GET maxmemory-policy` and rejects `allkeys-*`.
- The fence key `__pg_redis_async:<uuid>:<db_oid>:<target>` must be manually pre-seeded by an operator and persisted forever across restarts; a Redis cache restart wipes the key and permanently halts delivery until manual intervention.

#### Tension C: Connection Pooling Without Concurrent Execution

`0.0.2` added `bb8 0.9.1` (`min_pool_size` / `max_pool_size` up to 32 per target), yet `src/worker.rs:461, 560` strictly enforces **one in-flight task per target** and moves `p.session` (`Pool`) by value into that task:

- At most **1 connection** can ever be checked out from `bb8::Pool` at any moment.
- Sockets `2..min_pool_size` remain permanently idle while consuming Redis `maxclients`, file descriptors, TLS state, and background maintenance ticks.
- `redis::aio::MultiplexedConnection` is already multiplexed over a single TCP connection, so wrapping it in a serialized `bb8` pool adds a full extra network RTT on every batch (`Manager::is_valid` -> `EVAL check_fence`) for zero concurrency gain.

#### Tension D: Synchronous SPI Interleaved with Single-Threaded Async I/O

```mermaid
flowchart LR
    subgraph Current["Current Single-Thread Sender Loop (worker.rs)"]
        S1["SPI _settings() (1 PG tx)"] --> S2["SPI _take() + _evaluate() (up to 100ms, 1 target/tick)"]
        S2 --> S3["rt.spawn(apply) (Tokio NOT running)"]
        S3 --> S4["rt.block_on(sleep 2ms / 1ms)"]
        S4 --> S5["PG wait_latch(4ms / 250ms) (Tokio FROZEN)"]
        S5 --> S1
    end
```

Because `rt` is a `tokio::runtime::Builder::new_current_thread()` (`src/worker.rs:364`) driven only inside `rt.block_on(sleep(...))` (`src/worker.rs:613-615`), PostgreSQL SPI execution and `WaitLatch` completely freeze all Tokio timers, TCP I/O, TLS handshakes, and `bb8` pool maintenance for all 16 targets in the database.

#### Tension E: Monolithic Upgrade Barrier and Global Version Coupling

`src/worker.rs:349` requires `extversion = env!("CARGO_PKG_VERSION")` (exact string match), while `src/utility.rs:68` refuses `ALTER EXTENSION` unless `outbox_active` is completely empty (including all `dead` letters), the database is removed from `pg_redis_async.databases`, and all targets are sealed. Consequently, even a minor bugfix release (`0.0.2` -> `0.0.3`) forces a cluster-wide write freeze, full queue/dead-letter drain or retirement across every database, PostgreSQL restart, and per-database upgrade before any delivery can resume.

---

## 3. Performance & Scalability Analysis

All ceilings below are derived analytically from the current SQL and Rust source code (no synthetic claims; empirical verification items are specified in [Section 6](#6-required-benchmark--verification-matrix)).

### 3.1 Hard Quantitative Ceilings

| Bottleneck | Exact Hard Ceiling | Source Mechanism | Impact |
| --- | --- | --- | --- |
| **Default sustained enqueue rate (per target)** | **3.03 tickets/s** | `max_terminal = 262,144` (`sql/storage.sql:236, 282`) ÷ `applied` retention `86,400s` (`sql/sender.sql:472`). `reserved = active + applied + retired` (`sql/storage.sql:222`). | Exceeding 3.03 tickets/s on one target exhausts `reserved` within 24h and aborts business writes with `53000`. |
| **Default sustained enqueue rate (DB-wide)** | **12.14 tickets/s** | DB `max_terminal = 1,048,576` (`sql/storage.sql:236, 243`) ÷ `86,400s`. | Exceeding 12.14 tickets/s across all targets exhausts DB terminal budget and aborts business writes with `53000`. |
| **Maximum cleanup drain rate (DB-wide)** | **100 applied + 100 retired rows/s** | `_clean()` runs at most once per `1s` (`src/worker.rs:586`) with `LIMIT 100` per state (`sql/sender.sql:484, 495`). | Even with `1 minute` retention, sustained throughput above **100 tickets/s DB-wide** inevitably fills `receipt_terminal` and trips `53000`. |
| **Distinct-key delivery rate (single target)** | **~83 keys/s** (even at 0ms Redis RTT) | `_take()` picks **1 logical key** (`first_item LIMIT 1`, `sql/sender.sql:256-265`). Dispatch tick sleeps `2ms + 4ms` (`src/worker.rs:613-616`); completion tick runs `_result()` and `continue`s (`src/worker.rs:459`) into another `2ms + 4ms` sleep -> **>= 12ms per key**. | Distinct dirty keys cannot exceed ~83 keys/s per target regardless of Redis/PG hardware speed. |
| **Projection dispatch rate (DB-wide)** | **~166 projections/s** | `let mut projected = false;` (`src/worker.rs:396`) + `if projected { busy = true; continue; }` (`src/worker.rs:551-554`) restricts the entire database to **1 `_take` + `_evaluate` per 6ms loop**. | Adding more targets divides the 166/s budget across targets rather than scaling linearly. |
| **Concurrent enqueue transactions (DB-wide)** | **<= 16 open transactions** | `_reserve('', c)` (`sql/api.sql:482-502`) acquires `FOR UPDATE SKIP LOCKED` on one of **16** `budget` rows (`scope = ''`) held until `COMMIT`. | The **17th concurrent open transaction** that calls `enqueue` immediately fails with `53000: queue budget exhausted or reserved by concurrent writers` even when the queue is 99.9% empty. |
| **Per-transaction ticket cap** | **65,536 tracked rows** | `s.rows.len() >= 65536` (`src/lib.rs:182`). | Bulk backfills > 65,536 keys in one transaction fail with `transaction receipt limit exceeded` (undocumented in README/design). |
| **Concurrent `wait_synced` waiters (DB-wide)** | **64 waiters** (`6,400 queries/s` poll load) | `_wait_begin` (`sql/api.sql:747-755`) caps advisory lock slots at `0..63`; `wait_synced` loops with `pg_sleep(10ms)` (`sql/api.sql:806`). | 64 waiters generate 6,400 5-table join queries/s while holding 64 PG backends and adding up to 10ms tail latency. |

### 3.2 Per-Key Amplification Breakdown

Delivering **one single distinct logical key** currently executes all of the following work:

1. **Enqueue path (`sql/api.sql:516-589`)**:
   - `FOR KEY SHARE` on `target` + `FOR SHARE` on `projector`.
   - Inside `FOREACH` per key: 2× `SELECT ... FOR UPDATE SKIP LOCKED` + 2× `UPDATE budget` (no batch aggregation), 1× `INSERT INTO outbox_active` updating **5 indexes** (`PK`, `ready`, `oldest_pending`, `identity_order`, `dead_items`), 1× C `_track()`, and O(N²) `array_append(result, ...)` reallocation for `enqueue_batch`.
   - On `COMMIT`: `at_xact` acquires `REG.share()` `LWLock` (`src/lib.rs:159`) and scans up to 64 slots.
2. **Sender path (`src/worker.rs`, `sql/sender.sql`, `src/delivery.rs`)**:
   - **5 PostgreSQL SPI transactions per key**: `_settings()` (full `jsonb_agg` of all targets/runtimes), `_take()` (materialized `LIMIT 128` + correlated `NOT EXISTS` subquery), `_evaluate()` (runs `to_regprocedure` + **`pg_get_functiondef(f)` + `sha256`** on every key!), `_settings()` again on the next tick, and `_result()` (atomic `DELETE outbox_active` + `INSERT receipt_terminal` updating 3 indexes + N+1 `UPDATE budget` loop + `UPDATE runtime` generating a dead tuple per key).
   - **2× `REG.exclusive()` `LWLock` acquisitions per loop** (`worker.rs:381` for `sweep_us`, `worker.rs:287` twice for `flying` toggle), contending with every committing writer's `REG.share()`.
   - **Double JSON encoding & double RESP serialization**: `plan::compile()` encodes `Vec<Vec<String>>` as a JSON string (`src/plan.rs:174`) — double-escaping JSON payloads for `SET`/`JSON.SET` and forcing `cjson.decode` on Redis's main thread — and `apply_session()` calls `command.get_packed_command().len()` (`src/delivery.rs:449`) to check the 1 MiB limit, packing the entire RESP buffer a second time when calling `query_async`.
   - **2–3 serial Redis RTTs per key**:
     1. `bb8` default `test_on_check_out = true` calls `Manager::is_valid()` -> **uncached raw `EVAL check_fence`** (`src/delivery.rs:190-215`), completely redundant with `apply.lua:1` which checks the identical fence atomically.
     2. If `required_capabilities` is non-empty (e.g., `JSON.SET`), `COMMAND INFO` is sent on **every single key** (`src/delivery.rs:429-439`) instead of caching per connection/session.
     3. `EVALSHA apply.lua` executes `TIME` + `cjson.decode` + 2 commands (`SET` then `PEXPIREAT`/`PEXPIRE`) for 1 key, with duplicate keys pushed to `KEYS` without deduplication (`src/plan.rs:115`).
3. **Table & index bloat hazards**:
   - None of `budget`, `runtime`, `outbox_active`, or `receipt_terminal` sets `fillfactor` (e.g., `fillfactor = 50` on high-update `budget`/`runtime` for HOT updates) or tuned `autovacuum_vacuum_scale_factor` / `autovacuum_vacuum_threshold`.
   - `identity_order (target, projector, logical_key, revision)` (`sql/storage.sql:168`) indexes the full up-to-1 KiB `logical_key` across all states (including `dead`) and is not partial.
   - `outbox_active` bloat after an outage cannot be reclaimed via `VACUUM` truncation if any `dead` row sits near the tail of the heap.

### 3.3 Hot-Key Coalescing Degradation

`_take()` (`sql/sender.sql:217-275`) scans `LIMIT 128` rows ordered by `(next_attempt_at, seq)`, takes `first_item` (`LIMIT 1`), and coalesces only rows inside that 128-row window that match `(projector, revision, policy, logical_key)`:

- If 128 distinct hot keys cycle round-robin during an outage, coalescing efficiency drops to **1 row per batch (0% coalescing)**.
- A burst of 1,000 updates on one key requires 8 separate projections and 8 separate Redis round-trips (`ceil(1000 / 128)`).

---

## 4. Detailed Catalog of Flaws

### F-01: Dead-Letter Head-of-Line Deadlock Across Projector Revisions

- **Severity**: P0 (Critical — Permanent Liveness Failure)
- **Locations**: `sql/sender.sql:236-250` (`_take`), `sql/api.sql:405-427` (`activate_projector`)
- **Mechanism**: `_take()` filters candidates with:
  ```sql
  AND NOT EXISTS (
    SELECT FROM outbox_active older
    WHERE (older.target, older.projector, older.logical_key)
        = (a.target, a.projector, a.logical_key)
      AND older.revision < a.revision
  )
  ```
  Notice `older` does **not** exclude `older.state = 'dead'`.
- **Failure Scenario**:
  1. Projector `item` at `v1` (`revision = 1`) has a bug for key `'user:42'`. Ticket `(a, 100)` fails 10 times and becomes `state = 'dead'`.
  2. Maintainers deploy fixed `v2` and call `activate_projector('item', 'v2')` (`revision = 2`).
  3. Subsequent writes to `'user:42'` enqueue `(a, 101)` at `revision = 2`.
  4. Because `(a, 100)` remains in `outbox_active` as `dead` with `revision = 1 < 2`, `(a, 101)` and **every future update for `'user:42'` is permanently blocked in `pending` forever** until an admin pauses the entire target `a`, waits for quiescent, and manually calls `retire_receipts` on `(a, 100)`.
  5. Meanwhile, every blocked `pending` row remains at `next_attempt_at = '-infinity'`, causing `_take()` to repeatedly scan and skip all blocked rows via the `ready` index on every loop tick.
- **Design Root Cause**: Replaying an obsolete broken `v1` row when `v2` is already queued for the same key is also counterproductive even while `v1` is in `retry` — it causes stale-schema flicker or delays recovery by up to 30s per attempt.

### F-02: 16-Bucket Quota Contention Aborts Writers and Drops Sender Acks

- **Severity**: P0 (Critical — Production Outage & Deadlocks)
- **Locations**: `sql/storage.sql:206-243`, `sql/api.sql:468, 474-514, 569-586`, `sql/sender.sql:197-205, 359-372, 443-452, 509-519, 568-575`, `src/worker.rs:362`
- **Four Compounding Defects**:
  1. **17th concurrent writer crashes with `53000`**: `_reserve('', c)` uses `FOR UPDATE SKIP LOCKED` across only 16 database-wide rows (`scope = ''`). Because PostgreSQL holds `FOR UPDATE` row locks until `COMMIT`, any burst of >16 concurrent open transactions that touched `enqueue` exhausts all 16 unlocked rows and immediately raises `53000` on the 17th writer, aborting business transactions even when queue utilization is <0.1%.
  2. **Long business transactions cause sender `lock_timeout` ack drops**: The sender executes `SET lock_timeout = '150ms'` (`src/worker.rs:362`). If any open business transaction holds a `budget` row lock (e.g., `('', 3)`) for >150ms, the sender's `_finish()` (`_result()`), `_net()`, or `_clean()` blocks on that bucket and **aborts with `55P03` after Redis has already applied the write**. Combined with [F-04](#f-04-silent-swallowing-of-sender-spi-transaction-aborts), the sender immediately re-projects and re-delivers the same key in a tight loop every 150ms until the business transaction commits.
  3. **AB-BA deadlock across concurrent bucket updaters**: `_finish`, `_net`, `_result`, `_clean`, and `replay_dead_letter` all loop `ORDER BY seq` and run:
     ```sql
     UPDATE budget SET ...
     WHERE (scope = '' AND bucket = a.db_bucket)
        OR (scope = t AND bucket = a.target_bucket);
     ```
     This acquires row locks across arbitrary `(scope, bucket)` pairs in non-canonical order (each row in the loop can reference any bucket `0..15`). Concurrent `replay_dead_letter('a')` and `replay_dead_letter('b')`, or `configure_limits` (updating all 16 buckets) concurrent with `_finish`/`_clean`, can deadlock on `budget` rows.
  4. **Static 1/16 bucket slicing breaks `configure_limits` shrinkage and skews capacity**: `configure_limits` (`sql/api.sql:468`) divides the new limit rigidly by 16 (`$1 / 16`). Lowering `active_rows` fails with a `CHECK` violation whenever *any single bucket* exceeds `new_limit / 16`, even if total usage is well below `new_limit`. Similarly, one `enqueue_batch(1024)` concentrates all 1,024 rows in a single bucket (`pid % 16`), prematurely exhausting that 1/16 slice.

### F-03: Hard Mathematical Throughput and Retention Walls

- **Severity**: P0 (Critical — Guaranteed Exhaustion Under Real Workloads)
- **Locations**: `sql/storage.sql:222, 236, 243, 282`, `sql/sender.sql:256-275, 472-495`, `src/worker.rs:396, 459, 551-554, 586, 613-618`
- **Mechanism**: As quantified in [Section 3.1](#31-hard-quantitative-ceilings):
  - Default `applied` retention (`24h`) × `reserved = active + applied + retired` caps sustainable rate at **3.03 tickets/s per target** and **12.14 tickets/s DB-wide**.
  - `_clean()` (`100 rows/s` DB-wide) lacks `ORDER BY terminal_at`, loops row-by-row over `budget`, and stops running entirely when `desired = 'stopped'` (`src/worker.rs:608`).
  - The sender loop enforces **>= 12ms per distinct key** (`2ms` Tokio sleep + `4ms` `wait_latch` × 2 ticks because Tokio task completion never sets PostgreSQL's `procLatch` and completion `continue` skips immediate next dispatch) and **1 key per Redis RTT**.

### F-04: Silent Swallowing of Sender SPI Transaction Aborts

- **Severity**: P0 (Critical — State Desynchronization & Storm Loops)
- **Locations**: `src/worker.rs:58-75, 99-101, 410-460, 478-490, 509-515, 578-583`
- **Mechanism**: `write()` executes `let _ = tx(|| ...)` and discards the `Option<()>` return value. When any SPI transaction aborts (most commonly `lock_timeout = 150ms` from [F-02](#f-02-16-bucket-quota-contention-aborts-writers-and-drops-sender-acks), serialization/deadlock, or transient PG error):
  1. **`_result` failure (line 449)**: Redis already succeeded; PG ack is lost; `p.session` is retained; tickets stay `pending` at `-infinity` -> tight redelivery storm.
  2. **`_net` failure (line 414)**: Target network failure is not recorded; `runtime.retry_at` stays `NULL` -> zero-backoff reconnect storm every 6ms.
  3. **`_secret` failure (lines 479-488)**: `p.checked`, `p.generation`, and `p.digest` are mutated in memory **before** calling `write("_secret")`. If `_secret` aborts, subsequent ticks see `changed == false` and **permanently lose the credential-change generation rotation**.
  4. **`projection_invalid` `_result` failure (line 578)**: `event_attempts` is not incremented and `next_attempt_at` stays `-infinity` -> immediate poison re-evaluation storm.
  5. **Task panic silent drop (line 410)**: `if let Ok(d) = rt.block_on(h) && g == t.generation` silently discards `Err(JoinError)` if a Tokio task panics, recording no failure or log entry.
  6. **Unprotected `.expect()` outside `tx()` (line 559)**: `serde_json::from_value(raw.clone()).expect(...)` crashes the sender process outside `PgTryBuilder`, leaving stale `REG` shared memory (`proc_slot`, `flying`) until the launcher notices `BGWH_STOPPED` up to 500ms later.

### F-05: Standby Worker Fork/Log Storm and Silent Allowlist Wipeout

- **Severity**: P1 (High — Cluster Instability on Standbys & Config Reloads)
- **Locations**: `src/worker.rs:76-90, 107-126, 137-250, 349-355`
- **Three Defects**:
  1. **Hot standby 1-Hz fork + log storm**: `redis_async_launcher` never checks `pg_is_in_recovery()`. On a physical hot standby where `pg_redis_async.databases` is replicated via `postgresql.conf`, the launcher spawns a fresh `redis_async_sender` process for every allowlisted database every 1 second. Each sender connects, runs `SELECT NOT pg_is_in_recovery() ...` (`src/worker.rs:349`), fails qualification, emits `WARNING: pg_redis_async: database did not qualify...` (bypassing `warn_limited`'s 30s throttle because `LAST` is `thread_local!` in each freshly forked process!), and exits — repeating indefinitely at **1 backend fork + 1 log warning per second per database**. The exact same fork/log storm occurs whenever an allowlisted DB has an older/uninstalled extension version.
  2. **Silent total allowlist wipeout**: In `names()` (`src/worker.rs:118-120`), `if n.len() > 63 || v.len() == 64 { return vec![]; }` returns an empty list with **no warning** (even line 154's mismatch check sees `0 == 0`). One typo (>63 bytes) or adding a 65th database + `SIGHUP` silently terminates every active sender across the entire PostgreSQL instance.
  3. **Hardcoded `"postgres"` maintenance database**: Line 139 hardcodes `BW::connect_worker_to_spi(Some("postgres"), None)`. If the `postgres` database was dropped, renamed, or has `datallowconn = false`, the launcher crashes and restarts every 1 second forever.

### F-06: Error Misclassification Dead-Letters Healthy Queues

- **Severity**: P1 (High — Data Freshness Loss & Manual Recovery Burden)
- **Locations**: `src/delivery.rs:411-421, 455`, `src/install.lua:3-4`, `src/apply.lua:1`
- **Mechanism**:
  1. `classify()` (`src/delivery.rs:411-421`) matches `e.code()` against a static allowlist (`NOPERM`, `NOAUTH`, `OOM`, `READONLY`, `LOADING`, `BUSY`, `MASTERDOWN`, `MISCONF`, `CLUSTERDOWN`, `MOVED`, `ASK`, `TRYAGAIN`, `NOSCRIPT`) and sends **all other `Some(_)` error codes to `Failure::Event("redis_operation")`**.
  2. All writes execute inside `EVALSHA apply.lua`. On Redis 6.x (explicitly within `redis-rs` compatibility scope per `README.md`), errors from `redis.call(...)` inside Lua are wrapped under the **`ERR`** prefix (e.g., `-ERR Error running script ...: OOM command not allowed...`, `-ERR ... READONLY ...`, `-ERR ... NOPERM ...`). Even on Redis 7/8, errors such as `-ERR max number of clients reached`, `-CROSSSLOT`, or managed-proxy backend failover errors carry `ERR` or non-listed prefixes.
  3. Misclassifying a target outage as `Failure::Event` both **preserves the broken `p.session`** (`src/worker.rs:423`) and **burns `event_attempts` (10 tries) on every queued key**, dead-lettering the entire queue instead of applying target-level backoff (violating design §5.5).
  4. In `src/install.lua:3-4` and `src/apply.lua:1`, `redis.pcall('GET', KEYS[1])` returns an error table on `NOPERM` (ACL misconfiguration on the fence key). Because `type(current) ~= 'string'` / `current ~= ARGV[1]`, Lua returns `-1`, which `delivery.rs:398, 455` misreports as **`fenced`** instead of an ACL permission failure.

### F-07: Single-Thread Tokio Starvation and `bb8` Pooling Defects

- **Severity**: P1 (High — Remote Network Refill Timeouts & Wasted RTTs)
- **Locations**: `src/worker.rs:364-371, 402, 560, 611-621`, `src/delivery.rs:190-215, 236-261, 280-295, 304-322`
- **Five Defects**:
  1. **0.4% idle Tokio duty cycle breaks remote pool refills**: When `busy == false`, the sender executes `rt.block_on(sleep(1ms))` followed by `BW::wait_latch(250ms)` (`src/worker.rs:613-616`). A `bb8` background `min_idle` refill needs ~6–8 sequential network steps (DNS, TCP, TLS, AUTH, SELECT, CONFIG GET, `check_fence`, `SCRIPT LOAD`). On any non-loopback network (e.g., 5–15ms RTT), each step waits in the kernel for 250ms while Tokio is frozen inside `wait_latch`, causing total refill duration (`6–8 × 251ms = 1.5–2.0+ s`) to systematically hit `DEADLINE = 2s` (`connect_timeout`). Localhost tests (`tests/pooling.py`, <0.5ms RTT) mask this defect because multiple steps complete inside 1ms.
  2. **Concurrent hostname refills fail with `dns_pending`**: `socket()` (`src/delivery.rs:280-282`) uses `resolver.try_acquire_owned()` on a 1-permit semaphore per slot. When `min_pool_size > 1` and the target uses a DNS hostname (not a literal IP), `bb8` spawns multiple concurrent `open()` refill tasks; all tasks beyond the first immediately fail with `Failure::Target("dns_pending")`. (`tests/pooling.py` uses `127.0.0.1`, bypassing the semaphore.)
  3. **Redundant `EVAL check_fence` RTT on every batch**: `bb8` defaults to `test_on_check_out = true` and `Manager::is_valid()` (`src/delivery.rs:190-200`) executes uncached raw `EVAL check_fence` on every checkout, duplicating `apply.lua:1` and wasting 1 full RTT per key.
  4. **Zero concurrency from pooling + per-socket TLS rebuild + pause pool waste**: Only 1 task is ever in-flight per target; `open()` rebuilds `RootCertStore` (~140 roots) and `rustls::ClientConfig` on every socket (`src/delivery.rs:304-322`); `TcpStream::connect(list.as_slice())` tries DNS records sequentially without Happy Eyeballs; pause fencing (`!t.active`) calls `SCRIPT LOAD` and constructs a full `bb8::Pool` + reaper task only to drop it immediately (`src/worker.rs:431-435`).
  5. **Detached `JoinHandle` on `Peer` drop**: `Peer` holds `task: Option<(i64, JoinHandle<Done>)>` without a `Drop` impl calling `abort()`, detaching in-flight tasks on `peers.retain()` or sender shutdown until `rt.shutdown_timeout(100ms)`.

### F-08: Control-Plane Un-sealing and Upgrade Deadlocks

- **Severity**: P1 (High — Operational & Upgrade Friction)
- **Locations**: `sql/api.sql:49-129, 181-203, 229-252`, `sql/sender.sql:45-61, 582-600`, `src/utility.rs:56-74`, `src/worker.rs:349, 482-489`
- **Three Defects**:
  1. **Un-sealing already-paused targets**: Calling `set_target_pool()`, `rotate_target_security()`, `reload_credentials()` (via `_secret`), or repeating `set_database_delivery(false)` / `request_worker_stop()` increments `runtime.generation` even on targets that are already `enabled = false` and `sealed = generation` (`writer_epoch = sealed_epoch`). Immediately afterward, `sealed <> generation` causes `retire_receipts`, `retire_target`, `ALTER EXTENSION`, and `DROP EXTENSION` to fail until a live sender runs `_seal()`.
  2. **Allowlist-removal stop deadlock**: If an operator removes a database from `pg_redis_async.databases` and reloads *before* calling `request_worker_stop()` (when any target has `epoch > 0`), no sender exists to run `_seal()`/`_db_seal()`. `wait_worker_stopped()` always times out and `utility.rs:68` permanently blocks `ALTER EXTENSION` / `DROP EXTENSION` until the DB is re-added to the allowlist, started, and stopped again.
  3. **Empty-`outbox_active` upgrade barrier**: `utility.rs:68` requires `NOT EXISTS (SELECT FROM redis_async.outbox_active)` for every `ALTER EXTENSION pg_redis_async UPDATE`, blocking even additive/bugfix extension upgrades whenever a single `dead` letter or paused target backlog exists.

### F-09: Projection Sandbox, `statement_timeout` Leak, and Opaque Diagnostics

- **Severity**: P1 (High — Safety, Upgrade Breakage & Debuggability)
- **Locations**: `src/worker.rs:298-310, 562-583`, `sql/api.sql:310-359`, `sql/sender.sql:285-319`
- **Five Defects**:
  1. **Missing `READ ONLY` enforcement**: Contravening `docs/design/pg_redis_async.md:187`, `projection()` never runs `SET TRANSACTION READ ONLY`. PostgreSQL does not block a `STABLE` projector from invoking a `VOLATILE` helper that mutates tables or calls `enqueue()` recursively if `redis_async_sender` holds write privileges.
  2. **Leaked `STATEMENT_TIMEOUT` timer**: `enable_timeout_after(STATEMENT_TIMEOUT, 100)` (`src/worker.rs:300`) has no RAII `Drop` guard. If an uncaught PostgreSQL error longjmps out of `Spi::get_one_with_args` into `PgTryBuilder::catch_others`, `disable_timeout` (line 306) is skipped, leaving the 100ms timer armed for subsequent SPI work (`_settings`, `_result`, `_clean`).
  3. **7-way failure collapse into `projection_invalid`**: Function missing, digest mismatch, `USAGE`/`EXECUTE`/`SELECT` permission denied, SQL runtime exception, 100ms `statement_timeout`, `NULL` or >256 KiB output, and `plan::compile()` schema/prefix/size violations all produce the single string `projection_invalid` — violating design §5.5's requirement to alert distinctly on permission and registration errors.
  4. **`pg_get_functiondef` digest fragility**: Hashing `pg_get_functiondef(f)` (`sql/api.sql:353`, `sql/sender.sql:296`) on every key burns CPU while failing to cover helper functions/views called by the projector, AND breaks silently across PostgreSQL major upgrades or `pg_dump`/`pg_restore` whenever PostgreSQL changes `pg_get_functiondef` formatting (or `ALTER FUNCTION ... COST/SET`), dead-lettering all queued work with no migration path for immutable `projector_version` rows.
  5. **Permissive `search_path` during consumer SQL execution**: `_evaluate()` runs with `SET search_path = pg_catalog, redis_async, pg_temp` (`sql/sender.sql:288`), and `register_projector` does not require a pinned `search_path` on the registered function.

### F-10: Cache-Redis and Cloud Deployment Blockers

- **Severity**: P1 (High — Production Adoptability)
- **Locations**: `src/delivery.rs:71-116, 303-335, 364-388`, `src/install.lua`
- **Four Defects**:
  1. **Unconditional `CONFIG GET maxmemory-policy`**: Breaks AWS ElastiCache, GCP Memorystore, Azure Cache, and hardened Redis where `CONFIG` is disabled or restricted, and forces granting `@admin`/`config|get` to the runtime sender ACL.
  2. **No `allkeys-lru`/`allkeys-lfu` or ephemeral-cache recovery mode**: Standard cache Redis restarts wipe unpersisted fence keys and permanently stall delivery without automatic re-bootstrap or degraded cache-fencing options.
  3. **Credentials file restrictions break container secret mounts**: `O_NOFOLLOW` + exact `mode == 0o600` (`src/delivery.rs:78-86`) rejects read-only `0o400` secrets and Kubernetes projected/mounted Secrets (which rely on atomic `..data` symlinks).
  4. **Incomplete auth & TLS**: `material()` rejects empty `username` and `open()` always sends 2-arg `AUTH username password` (breaking legacy `requirepass`-only servers); `with_no_client_auth()` (`src/delivery.rs:320`) prevents mTLS.

### F-11: Oversubscribed 5s Rotation Thrashing

- **Severity**: P2 (Medium — Performance & Stability)
- **Locations**: `src/worker.rs:176-197, 616-621`
- **Mechanism**: Whenever `candidates.len() > pg_redis_async.max_workers`, the launcher sends `SIGTERM` to any worker alive >5s (`src/worker.rs:191`) — even if all databases are idle or if a worker is mid-batch. Killing a worker mid-batch discards in-flight Redis replies, tears down all TLS pools, and increments fence epochs every 5 seconds continuously.

### F-12: Security, Auth, and Schema Edge Cases

- **Severity**: P2 (Medium — Defense-in-Depth & Compatibility)
- **Locations**: `sql/api.sql:33-45, 530, 670-678, 725-727`, `sql/storage.sql:125`, `sql/sender.sql:945`, `sql/grants.sql:17`, `src/delivery.rs:60-65`
- **Defects**:
  1. **Receipt existence oracle**: `receipt_status()` returns `unknown` for non-existent `seq` and raises `42501` for another role's existing `seq` (`sql/api.sql:725-727`), allowing enumeration of cross-role write volume and rollback patterns over sequential `IDENTITY` IDs.
  2. **`SESSION_USER` breaks `SECURITY DEFINER` business wrappers**: `enqueue_batch()` authorizes against `SESSION_USER` (`sql/api.sql:530`), preventing consumers from encapsulating `enqueue()` inside narrow `SECURITY DEFINER` stored procedures called by lower-privileged application roles.
  3. **Hardcoded role names**: `redis_async_sender` (`sql/grants.sql`, `src/worker.rs`) and `redis_async_reader` (`sql/api.sql:671`) are hardcoded despite design §10.0.1 stating installers choose role names.
  4. **`regrole[]` dump fragility**: `policy.roles regrole[]` (`sql/storage.sql:125`) is not tracked by PostgreSQL `pg_shdepend`; dropping a referenced role causes later `pg_dump`/`pg_restore` of `redis_async.policy` to fail.
  5. **Minor disclosures & normalization**: `database_stats()` exposes cluster-wide `pg_redis_async.databases` GUC (`sql/sender.sql:945`); `configure_target` lowercases `redis_host` but preserves uppercase in default `tls_server_name` (`sql/api.sql:33, 37, 45`); `Auth.password` is not zeroized on drop.

### F-13: Observability, Plan Vocabulary, and Operational Gaps

- **Severity**: P2 (Medium — Operability & Expressiveness)
- **Locations**: `src/plan.rs:15-17, 58-78`, `src/apply.lua:8-13`, `src/lib.rs:36-42, 150-162`, `src/worker.rs:76-90, 286-294, 380-388`, `sql/storage.sql:174-187`, `sql/sender.sql:271, 818-977`
- **Defects**:
  1. **Observability blind spots**: `stats()` / `database_stats()` lack live/idle pool connection counts, commit-to-ack / projection / Redis RTT latencies, throughput/coalesce/reconnect/cleanup/abort counters, and sanitized error subcodes. `dead_letter` omits `logical_key`, `revision`, and subcode. `warn_limited` shares one 30s throttle across all distinct warnings in a process.
  2. **`REG` `LWLock` contention**: `worker.rs` takes `REG.exclusive()` every loop (`sweep_us`) and twice per batch (`flying`), contending with `REG.share()` in every committing backend's `XACT_EVENT_COMMIT` (`src/lib.rs:159`) even though `sweep_us` and `flying` fit in lock-free atomics.
  3. **Narrow Redis data-structure support & redundant scripts**: Built-in plans only support `SET`, root-only `JSON.SET`, and `DEL`; registered scripts only permit static lines of `SET`, `DEL`, `PERSIST`, `PEXPIREAT` (`src/plan.rs:16`), lacking `UNLINK`, `HSET`/`HDEL`, `SADD`/`SREM`, `ZADD`/`ZREM`, JSONPath updates, `JSON.DEL`, and conditional logic.
  4. **Minor runtime inefficiencies & skew**: `noop: true` still executes 2–3 Redis RTTs (`src/worker.rs:563-574`); `apply.lua:8-9` runs `SET` + `PEXPIREAT`/`PEXPIRE` as two commands instead of `SET ... PXAT/PX`; `ctx.projection_time` is captured in `_take()` (`sql/sender.sql:271`) instead of `_evaluate()`; `wait_synced` relies on `LIMIT 1` short-circuiting over side-effecting `pg_try_advisory_xact_lock` (`sql/api.sql:747-753`); `utility.rs:59` does not guard against `NULL` from `get_database_name`.
  5. **Hardcoded operational constants**: `DEADLINE` (2s), `STATEMENT_TIMEOUT` (100ms), `lock_timeout` (150ms), `idle_timeout` (60s), `reaper_rate` (5s), retry budget (10), backoff curve (`0.1 * 2^n`, cap 30s), `_clean` batch (100/s), `LIMIT 128`, and 64 wait slots are all compiled constants with no GUC or SQL tuning.

### F-14: Specification vs. Implementation Drift

| Topic | Stated in `docs/design/pg_redis_async.md` | Actual `0.0.2` Code |
| --- | --- | --- |
| Batching & pipelining | §5.2, §5.3, §11: 128-row / 512-op / 1-MiB batches; pipeline independent atomic groups across receipts | `sql/sender.sql:256-275`: strictly **1 logical key** per Redis RTT (`first_item LIMIT 1`); zero cross-key pipelining |
| Read-only projection tx | §5.2 line 187: projections run in a short **read-only** `READ COMMITTED` tx | `src/worker.rs:298-310`: never sets `READ ONLY` |
| Index footprint | §2.2 line 83: "核心索引精简为三组" (3 core index groups) | `sql/storage.sql:156-203`: **8 indexes** (5 on `outbox_active` including non-partial `identity_order`, 3 on `receipt_terminal`) |
| Wait notifications | §6.2 line 280: status notifications as hint with polling fallback | `sql/api.sql:781-807`: pure `10ms` `pg_sleep` polling; zero notification wakeup |
| Role naming | §10.0.1 line 475: final role names chosen by installer | `sql/grants.sql:17`, `src/worker.rs:322`, `sql/api.sql:671`: `redis_async_sender` and `redis_async_reader` hardcoded |
| Permission error alerts | §5.5 line 240: high-priority alerts for permission/registration errors | `sql/sender.sql:295-318`, `src/worker.rs:580`: collapsed into generic `projection_invalid` |
| Logical dump tables | §2.2 line 87: lists `database_control` in `pg_extension_config_dump` | `sql/storage.sql:293-309` & §10.3: `database_control` intentionally excluded |
| SQL API listing | §7 lines 290-337: omits `set_target_pool` and `set_retention` | Present in `sql/api.sql:229-269` and §3.2 / §10.3 |
| Non-blocking target isolation | §5.2 line 185: one target must not stall other targets | `src/worker.rs`: 1 target dispatch per 6ms loop; SPI and `wait_latch` freeze Tokio for all targets |

---

## 5. Remediation & Target Architecture Specification

To resolve every P0–P2 defect without compromising `pg_redis_async`'s core transactional and fencing guarantees, remediation is specified in three phased milestones:

- **Phase 1 (v0.0.3 — Correctness, Liveness & Stability Fixes)**: Zero-API-breakage fixes eliminating deadlocks, silent ack drops, standby storms, error misclassification, and idle refill timeouts.
- **Phase 2 (v0.1.0 — Throughput, Concurrency & Storage Redesign)**: Decoupled I/O loop, multi-key batching/pipelining, contention-free quotas, scalable cleanup, and dirty-set coalescing mode.
- **Phase 3 (v0.2.0 — Cache-Native Operations, Richer Commands & Online Upgrades)**: Managed/cache-Redis compatibility, expanded Redis data structures, wait wakeups, observability, and zero-drain patch upgrades.

### 5.1 Phase 1 Specification: Correctness, Liveness & Stability (v0.0.3)

1. **Fix Revision Head-of-Line Deadlock ([F-01](#f-01-dead-letter-head-of-line-deadlock-across-projector-revisions))**:
   - Update `_take()`'s `NOT EXISTS` predicate to filter `AND older.state IN ('pending', 'retry')` so `dead` rows never block newer revisions.
   - Convert `identity_order` into a partial index `WHERE state IN ('pending', 'retry')`.
   - Optionally (configurable per projector, recommended default), allow a ready row at higher `revision` to supersede lower-revision `pending`/`retry` rows for the same `(target, projector, logical_key)` in the same batch (marking superseded older tickets `applied` with reason `'superseded_by_revision'` once the newer revision applies, or strictly draining active older revisions only while non-dead).
2. **Eliminate Silent SPI Failure Swallowing ([F-04](#f-04-silent-swallowing-of-sender-spi-transaction-aborts))**:
   - Change `write()` to return `bool` / `Result<(), SpiAbort>` and propagate failure explicitly:
     - If `_result()` aborts after Redis success, keep tickets unacknowledged, log the target name and error class, and apply a short bounded local retry backoff (e.g., 50–250ms) instead of spinning immediately.
     - If `_net()` aborts, record an in-memory per-target local retry deadline so the worker does not storm Redis.
     - Mutate `p.checked` / `p.digest` / `p.generation` **only after** `_secret()` commits (`Ok(())`).
     - Handle `Err(JoinError)` from `rt.block_on(h)` by logging and invoking `_net(..., "worker_task_panic")`.
     - Remove panicking `.expect()` calls outside `tx()` (`worker.rs:559`); treat malformed internal metadata as a logged error and break cleanly after resetting shared memory.
3. **Fix Launcher Standby Storm, Allowlist Validation & Maintenance DB ([F-05](#f-05-standby-worker-forklog-storm-and-silent-allowlist-wipeout))**:
   - In `redis_async_launcher`, check `SELECT pg_is_in_recovery()` each cycle; while in recovery, terminate any running children, skip spawning, and sleep cleanly (waking on promotion or `SIGHUP`).
   - Track per-database consecutive qualification failures in the launcher with exponential spawn backoff (`1s -> 2s -> 4s -> ... -> 60s`, reset on `SIGHUP` or `@start` wake) and log once per state transition rather than per forked process.
   - In `names()`, validate each entry individually: warn and skip any invalid (>63 bytes) or excess (>64th) entry while keeping all valid databases active.
   - Support an optional `pg_redis_async.maintenance_database` GUC (default `'postgres'`, falling back gracefully with a clear rate-limited warning if unreachable).
4. **Fix Redis Error Classification & Lua Fence Diagnostics ([F-06](#f-06-error-misclassification-dead-letters-healthy-queues))**:
   - In `src/install.lua` and `src/apply.lua`, inspect `type(current) == 'table' and current.err` after `redis.pcall('GET', KEYS[1])` and propagate `redis.error_reply(current.err)` instead of collapsing `NOPERM` into `-1` (`fenced`).
   - In `delivery::classify()`, inspect **both** `e.code()` and the error message body for embedded target-level prefixes/conditions (`OOM`, `READONLY`, `NOPERM`, `NOAUTH`, `LOADING`, `BUSY`, `MASTERDOWN`, `MISCONF`, `CLUSTERDOWN`, `MOVED`, `ASK`, `TRYAGAIN`, `max number of clients`, `EXECABORT`) so Redis 6.x Lua-wrapped errors and proxy errors always trigger `Failure::Target` (closing the pool + target backoff) instead of dead-lettering tickets.
   - Restrict `Failure::Event` strictly to known deterministic command/data errors (e.g., `WRONGTYPE`, `ERR unknown command`, `ERR value is not an integer`, `ERR syntax error`, JSONPath errors, `missing_capability`, `plan_too_large`), defaulting unknown/ambiguous errors fail-safely to `Failure::Target` or bounded-retry with explicit classification.
5. **Harden Projection Execution & Error Granularity ([F-09](#f-09-projection-sandbox-timeout-leak-and-opaque-diagnostics))**:
   - Execute `SET TRANSACTION READ ONLY` inside `projection()`.
   - Replace raw `enable_timeout_after`/`disable_timeout` with an RAII `TimeoutGuard` (disabling `STATEMENT_TIMEOUT` in `Drop`) or `SET LOCAL statement_timeout`.
   - Pin `_evaluate()` to `SET search_path = pg_catalog` before `EXECUTE`, and require registered projectors to declare an explicit `proconfig` `search_path` (or document/enforce in `register_projector`).
   - Return structured error codes from `_evaluate()` and `plan::compile()`: `projector_missing`, `projector_digest_mismatch`, `projector_permission_denied`, `projector_timeout`, `projector_sql_error`, `projector_null_output`, `projector_output_too_large`, `plan_schema_invalid`, `plan_prefix_forbidden`, `plan_limit_exceeded`, `script_not_allowed`. Surface permission/registration errors in a dedicated `config_errors` counter and high-priority warning log.
6. **Fix Control-Plane Un-sealing & Offline Seal Path ([F-08](#f-08-control-plane-un-sealing-and-upgrade-deadlocks))**:
   - In `_control()` and `_secret()`, if a target is already `NOT enabled AND sealed = generation AND writer_epoch = sealed_epoch` (no live session ever granted since last seal), keep `sealed = generation` when incrementing `generation` for `pool`, `rotate`, `pause`, `stop`, or `_secret` so paused targets remain quiescent.
   - In `request_worker_stop()`, if `NOT EXISTS (SELECT FROM runtime WHERE writer_epoch > sealed_epoch)` and no worker holds the advisory lock, seal `database_control` and `runtime` immediately in SQL so removing a DB from the allowlist first cannot deadlock `ALTER EXTENSION` / `DROP EXTENSION`.
7. **Eliminate Immediate `bb8` & DNS Refill Bugs ([F-07](#f-07-single-thread-tokio-starvation-and-bb8-pooling-defects))**:
   - Set `.test_on_check_out(false)` on `bb8::Pool` (because `apply.lua:1` already verifies the fence atomically on every execution, and `has_broken` already drops broken/closed sockets!). Retain `check_fence` only on new refill socket open (`open(self, false)`).
   - Cache `Arc<rustls::ClientConfig>` per `(target, material_digest)` and cache verified `COMMAND INFO` capabilities per `Session` (invalidated on reconnect).
   - Replace per-slot 1-permit `try_acquire_owned()` with a shared per-target coalesced DNS lookup (single-flight future or short-TTL resolved address cache bounded by 1 blocking thread per slot) + Happy Eyeballs connection attempt.
   - Skip `SCRIPT LOAD` and `bb8::Pool` creation when `connect()` runs solely for pause fencing (`!t.active`): open 1 connection, run `install.lua`, close immediately.
   - Implement `Drop for Peer` calling `h.abort()` on any active `JoinHandle`.
8. **Fix `budget` Deadlock Order & Aggregated Updates ([F-02](#f-02-16-bucket-quota-contention-aborts-writers-and-drops-sender-acks))**:
   - Short-term (before Phase 2's quota redesign): replace all per-row `UPDATE budget` loops in `_finish`, `_net`, `_result`, `_clean`, and `replay_dead_letter` with a single aggregated CTE `GROUP BY (scope, bucket)` updated in strict canonical order `ORDER BY scope, bucket` (using `SELECT ... FROM budget WHERE ... ORDER BY scope, bucket FOR UPDATE` first).
   - Add `ORDER BY terminal_at` to `_clean()` and aggregate `enqueue_batch` into a single bucket reservation per scope + single set-based `INSERT INTO outbox_active ... SELECT ... FROM unnest(...) WITH ORDINALITY` (eliminating per-key loops and O(N²) `array_append`).
   - Increase sender `lock_timeout` or retry on `55P03`, and set `fillfactor = 50` on `budget` and `runtime`.
   - Lowercase default `tls_server_name` consistently with `redis_host` in `configure_target`.

### 5.2 Phase 2 Specification: High-Throughput Runtime, Quotas & Coalescing Mode (v0.1.0)

```mermaid
flowchart LR
    subgraph PG["PG Background Worker Main Thread (SPI only)"]
        L["WaitLatch (woken by commit OR I/O thread)"] --> B["Single RO Tx: _take_batch(N keys) + bulk _evaluate()"]
        B --> CH1["Bounded Channel (WorkBatch)"]
        CH2["Bounded Channel (BatchResult)"] --> ACK["Single Aggregated _result_batch() + _clean()"]
        ACK --> L
    end
    subgraph IO["Dedicated Tokio I/O Thread (Never Frozen by SPI)"]
        CH1 --> PIPE["Per-Target Async Loop (Pipelined Multi-Key EVALSHA)"]
        PIPE --> R["Redis Target A / B Pools"]
        R --> PIPE
        PIPE --> CH2
        PIPE -. "SetLatch(proc_slot)" .-> L
    end
```

1. **Decoupled Tokio I/O Thread + Latch Wakeup ([F-03](#f-03-hard-mathematical-throughput-and-retention-walls), [F-07](#f-07-single-thread-tokio-starvation-and-bb8-pooling-defects))**:
   - Move the Tokio runtime onto a **dedicated OS thread** inside the sender process (making zero PostgreSQL C API calls except thread-safe `SetLatch` on `MyProc->procLatch` via an atomic/handle — or writing to a self-pipe/eventfd waited alongside `WaitLatchOrSocket` via `WaitEventSet`!).
   - **Key invariant**: PostgreSQL SPI calls run exclusively on the main BGW thread; network I/O, TLS handshakes, and pool maintenance run continuously on the Tokio thread and are **never frozen** by slow SQL projections or `WaitLatch`.
   - Whenever any target task finishes on the Tokio thread, it posts its `Done` message to the result channel and immediately wakes the main BGW thread's `WaitEventSet` (0ms wakeup latency instead of 4ms/250ms polling sleeps!).
   - Remove the `if projected { continue; }` cap so all ready targets can be dispatched in the same sweep, and immediately dispatch the next batch for a target right after committing its `_result()` without sleeping.
2. **True Multi-Key Batching, Pipelining & Binary/Compact Wire Encoding ([F-03](#f-03-hard-mathematical-throughput-and-retention-walls), [F-13](#f-13-observability-plan-vocabulary-and-operational-gaps))**:
   - Extend `_take_batch(target, max_rows, max_keys)` to select up to `K` distinct `(projector, revision, policy, logical_key)` identities (default `K = 32`, bounded by 128 total rows and 1 MiB total wire bytes), coalescing duplicate ready rows per identity within a larger scan window (e.g., `512` rows).
   - Evaluate the selected identities in a single short `READ ONLY` `READ COMMITTED` transaction (with per-identity subtransaction `BEGIN ... EXCEPTION` isolation and a shared/per-identity timeout budget), returning per-identity compiled wire units.
   - Deliver all compiled units in the batch over **one Redis pipeline** (`redis::pipe()`) of independent `EVALSHA apply.lua` calls (one per identity so each identity preserves atomic multi-key execution and independent per-receipt error classification!).
   - Eliminate double JSON encoding: pass command tuples as flat RESP `ARGV` arguments (`[op_count, opcode, key_idx, arg1, ...]`) instead of JSON-inside-JSON, deduplicate `KEYS` per identity, use single-command `SET key val PXAT/PX ...`, and remove double `get_packed_command()` serialization by computing wire length incrementally during compilation.
   - Allow `noop: true` to complete without a Redis round-trip (or make `noop_verify_fence` opt-in), avoiding 2–3 wasted RTTs when a projection confirms nothing changed.
   - Support optional per-target concurrent in-flight batches (`max_inflight_batches`, default `1`; up to `max_pool_size`) **only** when keys are partitioned/disjoint across in-flight batches (guaranteeing no two in-flight batches touch the same `(projector, logical_key)`), giving `max_pool_size > 1` real throughput value.
3. **Contention-Free Quotas & Decoupled Terminal Accounting ([F-02](#f-02-16-bucket-quota-contention-aborts-writers-and-drops-sender-acks), [F-03](#f-03-hard-mathematical-throughput-and-retention-walls))**:
   - Replace the 16-row `budget` `FOR UPDATE SKIP LOCKED` admission bottleneck with **lock-free shared-memory atomic counters** (`AtomicI64` per target/DB for `active_rows`, `active_bytes`, `terminal_rows`) initialized from catalog/table counts on startup/recovery and adjusted via `XACT_EVENT_COMMIT` / `XACT_EVENT_ABORT` / `SUBXACT_EVENT_ABORT_SUB` (exact reservation in shared memory on enqueue, released immediately on rollback, zero row locks in PostgreSQL!).
   - **Result**: Unlimited concurrent writers (>1,000 concurrent open transactions without `53000` lock collisions), zero `budget` MVCC bloat, zero AB-BA deadlocks, and zero `lock_timeout` ack drops!
   - Decouple `receipt_terminal` cleanup and retention from primary write failure:
     - Support configurable overflow policy per target/DB: `backpressure` (current strict `53000`), `evict_oldest_applied` (trim oldest `applied` receipts past a minimum floor before rejecting writes), or `fail_open_resync` (trip target circuit breaker into `resync_required` instead of aborting OLTP commits).
   - Scale `_clean()` with adaptive batch sizing (e.g., `1,000–10,000` rows/sweep looping up to a `50ms` time budget per second while backlog exists) and **time-range partitioned `receipt_terminal`** (e.g., hourly/daily partitions dropped in O(1) once expired, removing per-row DELETE WAL and index bloat).
   - Convert `Slot.sweep_us` and `Slot.flying` in shared memory (`src/lib.rs:26-42`) to `AtomicI64` / `AtomicU32` so committing backends never block on `REG.exclusive()`.
4. **Two Explicit Enqueue Modes: Receipted vs. Coalesced Dirty-Key ([Section 2.2 Tension A](#tension-a-dirty-cache-maintenance-vs-mandatory-per-event-audited-receipts))**:
   - Keep `enqueue()` / `enqueue_batch()` for workflows requiring exact `(target, seq)` receipts and `wait_synced()`.
   - Add a first-class **coalesced dirty-key API**: `redis_async.mark_dirty(target text, projector text, logical_key text)` / `mark_dirty_batch(...) -> void`:
     - Stores state in a dedicated `redis_async.dirty_set (target, projector, logical_key PRIMARY KEY, ...)` using atomic upsert (`INSERT ... ON CONFLICT DO UPDATE SET dirty_gen = dirty_gen + 1, next_attempt_at = '-infinity'`).
     - Writes **zero rows** to `receipt_terminal`, bounds active storage strictly by distinct key cardinality regardless of hot-key update frequency, and converges continuously without retention pressure.
     - Safe against concurrent updates during delivery via a `dirty_gen` check on completion: delete from `dirty_set` only `WHERE dirty_gen = $taken_gen` (if a newer commit bumped `dirty_gen` while Redis was in-flight, the key stays dirty and re-projects automatically!).

### 5.3 Phase 3 Specification: Cache-Native Operations, Richer Commands & Online Upgrades (v0.2.0)

1. **Managed-Redis & Cache-Mode Fencing Options ([F-10](#f-10-cache-redis-and-cloud-deployment-blockers))**:
   - Make eviction-policy verification configurable per target: `eviction_check => 'strict' | 'best_effort' | 'disabled'` (`strict` default preserves current behavior; `best_effort` warns when `CONFIG GET` is denied by ACL/managed Redis instead of failing closed; `disabled` skips `CONFIG GET`).
   - Add explicit per-target `fence_mode`:
     - `strict_persistent` (current default: pre-seeded persistent fence key, requires `noeviction`/`volatile-*`).
     - `auto_bootstrap_cache` (opt-in for ephemeral / `allkeys-lru` caches: extension initializes missing fence keys using a timestamp+UUID-prefixed monotonic epoch `SET ... NX` on connect and treats lost fence keys after a Redis restart as a cache-cold event with a dedicated metric/alert rather than permanent halt, clearly documenting the weaker stale-write guarantee across full Redis crashes).
   - Support `0400` and `0600` credential files, symlink-following with post-open `fstat()` verification (UID + mode `<= 0o600`, no group/other bits — enabling Kubernetes Secrets and Vault Agent), single-arg `AUTH <password>` when `username` is omitted, and optional client certificate/key mTLS in `credentials_file`.
2. **Expanded Plan Vocabulary & Useful Registered Scripts ([F-13](#f-13-observability-plan-vocabulary-and-operational-gaps))**:
   - Extend built-in `Op` enum with `unlink`, `hset`, `hdel`, `sadd`, `srem`, `zadd`, `zrem`, `json_set` (with explicit `path`, defaulting to `$`), and `json_del`.
   - Add a `min_version` / conditional-write primitive (e.g., compare a version field or timestamp before overwriting) and allow `PEXPIRE` / `UNLINK` / `HSET` / `HDEL` in registered script templates.
3. **Wait Wakeups & Reduced Polling ([F-14](#f-14-specification-vs-implementation-drift))**:
   - Add a lightweight shared-memory wait generation counter + per-waiter latch/condition variable (`ConditionVariable` in PG shmem) signaled by the sender after `_result()` / `_seal()` commits, so `wait_synced()` and `wait_quiescent()` sleep via `WaitLatch` / `ConditionVariableTimedSleep` and wake in <1ms instead of 10ms `pg_sleep` loops.
   - Fix `wait_synced` advisory slot acquisition to avoid side-effecting `WHERE ... LIMIT 1` SQL (use a PL/pgSQL `FOR b IN 0..63 LOOP` loop).
4. **Security, Upgrade & Lifecycle Polish ([F-08](#f-08-control-plane-un-sealing-and-upgrade-deadlocks), [F-11](#f-11-oversubscribed-5s-rotation-thrashing), [F-12](#f-12-security-auth-and-schema-edge-cases))**:
   - **Version-compatible patch upgrades**: Compare an explicit SQL schema ABI version (e.g., `schema_version = 2`) instead of exact `CARGO_PKG_VERSION`, and allow `ALTER EXTENSION UPDATE` for additive migrations when delivery is paused/quiescent even if `outbox_active` is non-empty.
   - **Work-aware oversubscribed scheduling**: Only rotate workers when another allowlisted database actually has pending/due work (tracked via shared-memory dirty flag set in `at_xact` + periodic lightweight check), and use a graceful drain signal rather than abrupt 5s `SIGTERM` mid-batch.
   - **Auth & schema hardening**: Unify `receipt_status` unauthorized vs missing behavior (or document explicit opt-in privacy mode returning `unknown` to prevent sequential ID enumeration); evaluate `CURRENT_USER` vs `SESSION_USER` via explicit `authorization_mode` or wrapper role policy; replace `policy.roles regrole[]` with role-name text validated on use (or handle dropped roles cleanly for `pg_dump`); remove hardcoded `redis_async_reader` in favor of an explicit extension grant/table; remove cluster-wide `allowlist` from `database_stats()` for non-superusers; zeroize in-memory `Auth.password`; replace fragile `pg_get_functiondef` hashing with an explicit opt-in digest mode or canonical OID + `xmin`/DDL event-trigger check.
5. **Production Observability & Tunable Limits ([F-13](#f-13-observability-plan-vocabulary-and-operational-gaps))**:
   - Expose live pool stats (`pool_connections_total`, `pool_connections_idle`, `pool_connections_in_use`), latency metrics (`last_projection_ms`, `last_redis_rtt_ms`, `p95_commit_to_ack_ms` or rolling buckets), and cumulative counters (`total_applied`, `total_coalesced`, `total_batches`, `total_reconnects`, `total_clean_deleted`, `total_spi_aborts`, `config_errors`) in `stats()` / `database_stats()`.
   - Expose sanitized `error_subcode` (and admin-only `logical_key` view) for dead-letter triage.
   - Expose operational timeouts and batch sizes as `SIGHUP` GUCs or per-target SQL settings (`connect_timeout_ms`, `command_timeout_ms`, `projection_timeout_ms`, `max_event_attempts`, `clean_batch_size`).
   - Synchronize `docs/design/pg_redis_async.md` with all actual SQL APIs, index lists, dump exclusions, and modes ([F-14](#f-14-specification-vs-implementation-drift)).

---

## 6. Required Benchmark & Verification Matrix

Every remediation phase must be validated with new automated tests in `tests/` and benchmarks tracked against `docs/acceptance.md`. None of the tests below exist in the current suite today; they specifically target the blind spots that allowed F-01 through F-13 to pass `0.0.2` checks.

### 6.1 Mandatory Regression Tests

| ID | Targets | Scenario | Pass Criterion |
| --- | --- | --- | --- |
| **R01** | F-01 | Enqueue key `k` on broken `v1` until `state = 'dead'`; activate fixed `v2`; enqueue `k` on `v2` | `v2` ticket reaches `applied` and Redis reflects `v2` without retiring the `dead` `v1` row; `_take` does not spin on blocked rows. |
| **R02** | F-02 | 64 concurrent client sessions open transactions, each calling `enqueue` and sleeping 300ms before `COMMIT` while sender delivers prior backlog | Zero `53000` false-exhaustion errors; zero sender `lock_timeout` aborts; zero deadlocks; exact quota accounting after commit/rollback mix. |
| **R03** | F-02 | Concurrent `replay_dead_letter('a')`, `replay_dead_letter('b')`, `_clean()`, `_finish()`, and `configure_limits()` | Zero PostgreSQL deadlock (`40P01`) errors; `budget` invariants hold. |
| **R04** | F-04 | Inject `lock_timeout` / simulated abort on `_result`, `_net`, and `_secret` | No zero-backoff retry storm; credential digest rotation is retried and committed once lock clears; no panics or stale `REG` slots. |
| **R05** | F-05 | Start physical hot standby with `pg_redis_async.databases` populated; reload with an invalid (>63-byte) entry alongside a valid DB | Zero sender fork storm on standby; zero repeated warnings; valid DB continues delivering when an invalid sibling entry is present. |
| **R06** | F-06 | Inject Redis `OOM` (`maxmemory`), `READONLY` (`REPLICAOF`), and `NOPERM` on both business keys and fence key via proxy/Redis 6 & 8 error formats | Classified as `Failure::Target` (or ACL error), NOT `Failure::Event` or `fenced`; zero tickets dead-lettered; delivery resumes after condition clears. |
| **R07** | F-07 | Run `pooling.py` with **hostname** target (not literal IP), `min_pool_size = 4`, and **20ms injected network RTT** while idle | All 4 idle connections establish without `dns_pending` or `connect_timeout`; single batch incurs **1 Redis RTT** (`EVALSHA` only, no extra `EVAL check_fence` or repeated `COMMAND INFO`). |
| **R08** | F-08 | Pause & confirm quiescent target `a`, then call `set_target_pool`, `rotate_target_security`, and `reload_credentials`; also remove DB from allowlist before `request_worker_stop` | Target remains sealed (`sealed = generation`); `retire_receipts`, `retire_target`, and `ALTER EXTENSION` succeed without deadlocking. |
| **R09** | F-09 | Register a `STABLE` projector that calls a `VOLATILE` helper attempting `INSERT`; test all 7 `_evaluate`/plan failure modes | Write attempt fails inside `READ ONLY` transaction; `STATEMENT_TIMEOUT` does not leak to next SPI tx; each failure mode produces a distinct diagnostic code. |
| **R10** | F-10 | Run against Redis with `CONFIG` disabled by ACL, symlinked `0400` Kubernetes-style credentials file, and `allkeys-lru` under opt-in cache mode | Target connects and delivers cleanly under configured modes without failing on `CONFIG GET` or symlinked `0400` secrets. |
| **R11** | F-11 | Configure 6 allowlisted DBs with `max_workers = 2` (1 busy, 5 idle; then 3 busy) | No 5s `SIGTERM` teardown of active batches or idle thrashing; pending DBs receive bounded fair service. |

### 6.2 Mandatory Performance Benchmarks

Measure against an unextended PostgreSQL baseline on real Linux containers (amd64 & arm64) and record exact commit SHA, PG/Redis versions, RTT, and hardware:

| Benchmark | Workload | Target Metrics (Post-Phase 2 Objectives) |
| --- | --- | --- |
| **B01: Distinct-key throughput** | 1 target, 0.5ms and 10ms RTT, distinct keys, 1–32 concurrent writers | Measure sustained keys/s, commit-to-ack p50/p95/p99, PG CPU, Redis RTTs/key. Target: **>= 2,000 keys/s** at 0.5ms RTT (vs ~83 keys/s today), <= 1 Redis RTT/batch. |
| **B02: Hot-key storm & dirty-set mode** | 10,000 updates/s across 100 hot keys during 30s outage + recovery | Measure `outbox_active` / `dirty_set` size, recovery drain time, and zero `53000` business aborts. |
| **B03: Sustained retention equilibrium** | 500 tickets/s DB-wide with `applied` retention = 1h / 24h | Verify `_clean()` / partition drop sustains >= 2× ingest rate with bounded disk, WAL, and autovacuum overhead (vs 12.14/s and 100/s ceilings today). |
| **B04: High writer concurrency** | 100 concurrent connections doing short and 500ms transactions with `enqueue` | Zero `53000` lock rejections, < 1ms p99 enqueue overhead, zero sender `lock_timeout` aborts. |
| **B05: Multi-target isolation** | Target A healthy (1ms RTT) + Target B blackholed / 100ms slow projection | Verify Target A p99 commit-to-ack degradation stays bounded while Target B stalls or backs off. |
| **B06: `wait_synced` fan-in** | 64 concurrent waiters awaiting commits at 200 tx/s | Verify latch-driven wakeup latency (< 5ms added overhead) and PG CPU reduction vs 10ms `pg_sleep` polling. |

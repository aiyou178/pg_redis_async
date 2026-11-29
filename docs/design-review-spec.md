# pg_redis_async Design, Performance, and Flaw Review Specification

Status: **Architecture & Code Review Specification** (initial baseline reviewed against `0.0.2` HEAD `71d7553` on 2026-11-28; round-1 audit of `0.2.0` HEAD `c91b100` in [Section 7](#7-020-implementation-audit--remediation-addendum) and round-2 audit of `0.2.0` HEAD `affa437` in [Section 9](#9-second-round-020-affa437-audit--remaining-defects) on 2026-11-29).  
Date: 2026-11-29.  
Scope: Complete audit of the current `pg_redis_async` design ([docs/design/pg_redis_async.md](design/pg_redis_async.md)), SQL schema and state machine ([sql/](../sql)), native PostgreSQL background worker and Redis runtime ([src/](../src)), packaging ([scripts/](../scripts)), and acceptance requirements ([docs/acceptance.md](acceptance.md)), followed by concrete remediation specifications.

> **Note on Baseline vs. Current Code**: Sections 1–6 preserve the original `0.0.2` (`71d7553`) review baseline and phased remediation plan verbatim. Source line references in Sections 1–6 refer to `71d7553`. [Section 7](#7-020-implementation-audit--remediation-addendum) records the round-1 audit of `0.2.0` (`c91b100`, `F-15`–`F-24`, `R12`–`R18`), [Section 8](#8-source-remediation-map-implementation-not-verification) records the round-2 implementation map, and [Section 9](#9-second-round-020-affa437-audit--remaining-defects) records the round-2 audit of `0.2.0` (`affa437`), including newly discovered and remaining defects (`F-25`–`F-31`) and regression requirements (`R19`–`R21`). [Section 10](#10-second-round-remediation-map-source-and-test-requirements) maps the subsequent source changes and test requirements. None of these implementation maps is compilation, execution or benchmark evidence.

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
| **P1** | [F-09](#f-09-projection-sandbox-statement_timeout-leak-and-opaque-diagnostics) | Security / Safety | `projection()` never sets `READ ONLY`; `enable_timeout_after(STATEMENT_TIMEOUT, 100)` lacks a `Drop` guard; all 7 failure modes collapse into `projection_invalid`; `pg_get_functiondef` SHA-256 breaks across PG major upgrades and `pg_dump`/`pg_restore`. |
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
5. **Harden Projection Execution & Error Granularity ([F-09](#f-09-projection-sandbox-statement_timeout-leak-and-opaque-diagnostics))**:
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

---

## 7. `0.2.0` Implementation Audit & Remediation Addendum

Reviewed against branch `codex/target-pooling-retention`, commits `ecbfbe8` and `c91b100` (version `0.2.0` unreleased, unbuilt/untested).

The `0.2.0` implementation completes the major architectural shifts outlined in Phases 1–3: a dedicated OS Tokio I/O thread with self-pipe wakeups (`src/io.rs`), lock-free shared-memory atomic quotas (`src/quota.rs`), coalesced `dirty_set` delivery (`sql/config.sql`), UTC-day partitioned `receipt_terminal`, multi-identity pipelined `EVALSHA` with flat RESP arguments (`src/plan.rs`, `src/apply.lua`), expanded Redis data-structure commands, managed-Redis/cache options, latch-driven wait wakeups (`src/shared.rs`), and schema ABI 2 additive upgrades.

However, static review of `c91b100` identifies **critical P0 defects** (including a default `template1` connection that blocks `CREATE DATABASE` cluster-wide, a `0.0.2--0.2.0` migration dump-configuration bug that corrupts post-restore quota accounting, and a UTC midnight partition/lock hazard), several **P1 correctness and concurrency flaws**, and **test/benchmark harness defects** that must be resolved before building, executing the acceptance matrix, or tagging `0.2.0`.

### 7.1 Remediation Status of Original Findings (`F-01`–`F-14`)

| ID | `0.2.0` Status (`c91b100`) | Assessment & Remaining Gaps (Static Review Only; Runtime Unverified) |
| --- | --- | --- |
| **F-01** | **Resolved** | `_take_batch()` (`sql/sender.sql:46-47, 51-52`) limits older-revision ordering checks to `state IN ('pending','retry')`, `identity_order` is partial (`sql/storage.sql:189`), and `replay_dead_letter()` replays only the active revision (`sql/sender.sql:199, 217`). |
| **F-02** | **Partially Resolved** | Replaced 16-row `budget` locks with shared-memory atomics (`src/quota.rs`). Remaining/new gaps: `_quota_init()` takes `SHARE ROW EXCLUSIVE` on active/dirty/terminal tables inside the first business transaction touching an unready scope (including newly configured targets), risking long lock holds and lock-upgrade deadlocks; `_admit()` over-reserves DB-wide quota until commit on failed target reserve; `evict_oldest_applied` runs `_trim_applied(t, 10000)` synchronously inside business DML holding global ACK lock `1970651255`; shmem scope slots (`4096`) never reclaim ([F-18](#f-18-quota-initialization-lock-hazards-deferred-release-over-reservation-and-synchronous-eviction)). |
| **F-03** | **Partially Resolved** | Added dedicated I/O thread, multi-key `_take_batch`, Redis pipelining, flat RESP args, `dirty_set`, partitioned `receipt_terminal`, and adaptive `_clean()`. Remaining/new gaps: UTC midnight partition race and `ACCESS EXCLUSIVE` DDL on ACK/clean paths ([F-17](#f-17-utc-midnight-partition-race-and-access-exclusive-lock-hazard)); per-row `account_terminal_state` trigger runs 1 `UPDATE terminal_partition_counts` per row (10,000 updates/sweep, [F-18](#f-18-quota-initialization-lock-hazards-deferred-release-over-reservation-and-synchronous-eviction)); N+1 `_result_batch` SPI commits for local noops/errors ([F-23](#f-23-projector-upgrade-breakage-and-runtime-lifecycle-bugs)); `tests/proxy.py` serializes pipelines under delay, invalidating B01 RTT measurements ([F-24](#f-24-observability-cleanup-and-testbenchmark-harness-defects)). |
| **F-04** | **Partially Resolved** | `write()` now propagates failures; `_result_batch`, `_net`, `_secret_update`, `_seal`, `_db_seal`, and `_clean` check outcomes with 50–250ms local backoff; panics become `Reply::Panic`; `.expect()` removed on metadata parse. Remaining gaps: `project_batch()` outer `tx()` abort blames every batch key with `projector_timeout` (`src/worker.rs:442`); `Io` uses blocking `SyncSender::send` inside Tokio and joins before dropping `rx` ([F-23](#f-23-projector-upgrade-breakage-and-runtime-lifecycle-bugs)). |
| **F-05** | **Regressed (P0)** | Standby `pg_is_in_recovery()` guard, per-entry allowlist skipping, and 1–60s qualification backoff are implemented. However, defaulting `maintenance_database` to `template1` when `databases` is empty blocks `CREATE DATABASE` cluster-wide (including the repo's own test harness), and falling back to `ns.first()` crash-loops if that DB does not exist yet or is dropped ([F-15](#f-15-launcher-defaults-to-template1-blocking-create-database-cluster-wide)). |
| **F-06** | **Partially Resolved** | Lua scripts now propagate `current.err`; `classify()` inspects code + detail and defaults unknown/proxy errors to `Failure::Target("redis_uncertain")`. New bugs: `text.contains("OOM")` false-matches benign words (`room`, `bloom`, `zoom`); `apply_batch()` erases `bb8::RunError::User(e)` into `"pool_checkout_timeout"` ([F-22](#f-22-delivery-classification-pool-error-erasure-stale-dns-and-credential-bugs)). |
| **F-07** | **Partially Resolved** | Dedicated I/O thread, `test_on_check_out(false)`, cached `Arc<ClientConfig>`, per-connection `COMMAND INFO` caching, single-flight `Resolver` with Happy Eyeballs, lightweight pause fencing, and `Peer`/`Session` drop cleanup are implemented. Remaining gap: 30s DNS cache is never invalidated on target connection failure or `Peer::reset()`, delaying failover recovery by up to 30s ([F-22](#f-22-delivery-classification-pool-error-erasure-stale-dns-and-credential-bugs)). |
| **F-08** | **Partially Resolved (P0 Upgrade Bug)** | Already-sealed paused targets stay sealed across pool/security/option/secret changes; offline stop seals in SQL when no granted writer exists; `utility.rs` permits additive `ALTER EXTENSION UPDATE` with queued/dead work. New P0 bug: `0.0.2--0.2.0` migration registers `terminal_partition_counts` and `resync_state` in `pg_extension_config_dump` ([F-16](#f-16-002--020-migration-dumps-runtime-tables-and-corrupts-post-restore-quotas)). Also `_seal`/`_db_seal`/worker exit miss latch wakeups ([F-20](#f-20-missing-latch-wakeups-on-seal-and-sender-exit)). |
| **F-09** | **Partially Resolved** | `READ ONLY` projection transactions, RAII `TimeoutGuard`, 11 distinct diagnostic codes, `config_errors`, canonical digest mode, and pinned `search_path` checks are implemented. Remaining/new issues: `_evaluate()` unconditionally breaks pre-`0.2.0` upgraded projectors lacking `SET search_path` ([F-23](#f-23-projector-upgrade-breakage-and-runtime-lifecycle-bugs)); default `digest_mode = 'none'` breaks existing `tests/boundaries.py:179-188` ([F-24](#f-24-observability-cleanup-and-testbenchmark-harness-defects)). |
| **F-10** | **Partially Resolved** | Added `eviction_check`, `fence_mode`, `0400`/`0600` symlink-following `fstat` credentials, 1-arg `AUTH`, and mTLS. New bugs: `_epoch()` sets `resync_required = true` on every connect for `auto_bootstrap_cache` (making `acknowledge_resync()` ineffective); `install.lua` rejects `strict_persistent` tokens after mode switch ([F-19](#f-19-auto_bootstrap_cache-permanent-resync_required-and-mode-switch-lockout)); `material()` allows empty password + client cert on `tls = 'disabled'` ([F-22](#f-22-delivery-classification-pool-error-erasure-stale-dns-and-credential-bugs)); `SET ... PXAT` silently raises minimum Redis version to 6.2+ ([F-21](#f-21-wire-lua-plan-and-redis-60-compatibility-bugs)). |
| **F-11** | **Partially Resolved** | Replaced 5s `SIGTERM` with `hot.dirty` / 30s probe and graceful `hot.drain` exit. Remaining gap: graceful drain breaks before updating `hot.dirty` (`src/worker.rs:943-974`), leaving drained idle DBs marked dirty; 1s minimum tenure + 30s idle probes can still churn busy DBs ([F-23](#f-23-projector-upgrade-breakage-and-runtime-lifecycle-bugs)). |
| **F-12** | **Resolved (Minor Gaps)** | Unified `unknown` receipt privacy default, `authorization_mode` (`session`/`effective`), `grant_receipt_reader`, configurable `sender_role`, `policy.roles text[]`, allowlist removed from `database_stats()`, normalized `tls_server_name`, and volatile secret wiping. Minor gap: unseparated digest fields and plaintext+cert acceptance in `material()` ([F-22](#f-22-delivery-classification-pool-error-erasure-stale-dns-and-credential-bugs)). |
| **F-13** | **Partially Resolved** | Expanded `Op` vocabulary, flat RESP wire format, local `noop`, expanded stats/views, atomic `shared::Hot`, and configurable target options. New bugs: `min_version` leading-zero comparison bug in `apply.lua`, unchecked `tail.len() > 512`, `JsonSet` sub-path `PERSIST` stripping TTL ([F-21](#f-21-wire-lua-plan-and-redis-60-compatibility-bugs)); stuck `in_flight` on generation change, leaked shmem slots ([F-23](#f-23-projector-upgrade-breakage-and-runtime-lifecycle-bugs)); dead `runtime.total_clean_deleted` column, `_result()` `ack_gt_1s` pollution, shared `warn_limited` throttle ([F-24](#f-24-observability-cleanup-and-testbenchmark-harness-defects)). |
| **F-14** | **Partially Resolved** | Rewrote `docs/design/pg_redis_async.md`, `README*.md`, `docs/acceptance.md`, and latch-driven waits. New drift introduced by [F-15](#f-15-launcher-defaults-to-template1-blocking-create-database-cluster-wide), [F-16](#f-16-002--020-migration-dumps-runtime-tables-and-corrupts-post-restore-quotas), [F-20](#f-20-missing-latch-wakeups-on-seal-and-sender-exit), and [F-21](#f-21-wire-lua-plan-and-redis-60-compatibility-bugs) (`SET PXAT` vs Redis version claim). |

### 7.2 Newly Identified & Remaining Defects (`F-15`–`F-24`)

#### F-15: Launcher Defaults to `template1`, Blocking `CREATE DATABASE` Cluster-Wide

- **Severity**: P0 (Critical — Cluster-Wide DDL Failure & Immediate Test Harness Breakage)
- **Locations**: `src/worker.rs:158-165`, `src/lib.rs:85-92`, `docs/design/pg_redis_async.md:86`, `README.md:149-154`
- **Mechanism**:
  1. When `pg_redis_async.maintenance_database` is unset and `pg_redis_async.databases` is empty (the default on fresh startup, during upgrade prep, and in `tests/integration.py:127`), `redis_async_launcher` connects to `"template1"` and holds the session open for the postmaster's lifetime.
  2. In PostgreSQL, any active session connected to `template1` blocks every `CREATE DATABASE <name>` (default `TEMPLATE template1`) with `ERROR: source database "template1" is being accessed by other users`. This breaks both production clusters and the repository's own `tests/integration.py:156, 161` and `tests/upgrade.py:10` on startup.
  3. Falling back to `ns.first()` causes the launcher to crash and restart every 1 second if the first allowlisted database has not been created yet or is dropped, and `maintenance_database` is `GucContext::Postmaster` so operators cannot redirect it without restarting PostgreSQL.
- **Required Fix**:
  - Never connect the launcher to `template1` (or any database with `datistemplate = true`).
  - Preferred: initialize the launcher without attaching to a specific database (`BackgroundWorkerInitializeConnection(NULL, NULL, 0)` / shared-catalog scan of `DatabaseRelationId` + `RecoveryInProgress()` C API), eliminating the maintenance database dependency altogether.
  - Alternative if SPI is kept: default `maintenance_database` to `"postgres"` (never `"template1"`), document that a non-template connectable database is required when `"postgres"` is absent, and handle connection failure with bounded backoff rather than locking a template database.

#### F-16: `0.0.2--0.2.0` Migration Dumps Runtime Tables and Corrupts Post-Restore Quotas

- **Severity**: P0 (Critical — Logical Backup/Restore Data & Quota Corruption)
- **Locations**: `sql/pg_redis_async--0.0.2--0.2.0.sql:1437-1438` (vs. `sql/storage.sql:236, 354-356`, `tests/tap/007_review_contracts.sql:66`)
- **Mechanism**:
  1. The upgrade script executes `pg_extension_config_dump('redis_async.terminal_partition_counts', '')` and `pg_extension_config_dump('redis_async.resync_state', '')`, contradicting both fresh installs and the design specification (`docs/design/pg_redis_async.md:60, 68`).
  2. After `pg_dump` / `pg_restore` of a database upgraded from `0.0.2` to `0.2.0`, `receipt_terminal` is restored empty while `terminal_partition_counts` restores historical non-zero counts. `_quota_init()` (`sql/config.sql:28-29`) then seeds phantom `applied`/`retired` terminal usage that can never be reclaimed (because no matching partitions or rows exist to drop or delete), permanently shrinking terminal quota and risking permanent `53000` admission failures.
  3. Dumping `resync_state` violates inert restore semantics and fails `tests/tap/007_review_contracts.sql:66` on upgraded databases.
- **Required Fix**:
  - Remove lines `1437-1438` from `sql/pg_redis_async--0.0.2--0.2.0.sql`.
  - Add an upgrade-path regression check asserting `extconfig` parity between fresh `0.2.0` and upgraded `0.0.1 -> 0.0.2 -> 0.2.0` installations, plus a real `pg_dump`/`pg_restore` check on an upgraded database.

#### F-17: UTC Midnight Partition Race and `ACCESS EXCLUSIVE` Lock Hazard

- **Severity**: P0 (Critical — ACK Aborts at UTC Midnight & Lock-Timeout Stalls)
- **Locations**: `sql/sender.sql:83-102, 151-159`, `src/worker.rs:553`
- **Mechanism**:
  1. `_ensure_terminal_partition()` (`sql/sender.sql:85-89`) computes `d := (clock_timestamp() AT TIME ZONE 'UTC')::date` and ensures only day `d`'s partition exists. `_finish()` (`sql/sender.sql:98`) then inserts into `receipt_terminal` using `DEFAULT clock_timestamp()`. If UTC midnight (`00:00:00Z`) crosses between line 85 and line 98, PostgreSQL raises `23514` (`no partition of relation "receipt_terminal" found for row`), aborting `_result_batch()` after Redis has already applied the batch.
  2. Both `CREATE TABLE ... PARTITION OF receipt_terminal` (inside `_finish()` on the ACK hot path) and `DROP TABLE redis_async.receipt_YYYYMMDD` (inside `_clean()`) acquire **`ACCESS EXCLUSIVE` lock on parent `receipt_terminal`** while the sender runs with `lock_timeout = '1s'` (`src/worker.rs:553`). Any concurrent reader (`receipt_status`, `wait_synced`, monitoring query, or `pg_dump`) holding `ACCESS SHARE` on `receipt_terminal` for >1s causes midnight rollover or partition cleanup to abort with `55P03` (`lock_timeout`), stalling ACKs and redelivering applied work.
- **Required Fix**:
  - Capture `now := clock_timestamp()` once in `_finish()`, pass `now` explicitly into both `_ensure_terminal_partition(now)` and `INSERT INTO receipt_terminal(..., terminal_at) VALUES (..., now)`.
  - Pre-create tomorrow's UTC partition (`d + 1`) proactively during `_clean()` (e.g., hours before UTC midnight) with non-fatal lock-timeout handling so `_finish()` rarely executes partition DDL on the hot path; also prefer creating the standalone table + `ATTACH PARTITION` (requiring `SHARE UPDATE EXCLUSIVE` instead of `ACCESS EXCLUSIVE`) and `ALTER TABLE ... DETACH PARTITION ... CONCURRENTLY` before `DROP TABLE` in a separate maintenance transaction outside `_result_batch` / `1970651255`.

#### F-18: Quota Initialization Lock Hazards, Deferred Release Over-Reservation, and Synchronous Eviction

- **Severity**: P0/P1 (Critical Concurrency & Latency Hazard)
- **Locations**: `sql/config.sql:16-41, 52-74, 146-178`, `sql/sender.sql:133-141`, `src/quota.rs:12, 186-199, 282-308`
- **Four Compounding Defects**:
  1. **`_quota_init()` table lock inside business transactions & upgrade deadlock (`sql/config.sql:22`, `sql/api.sql:400-401`)**: When any new target is added (or after restart before the sender runs), the first business transaction calling `enqueue()` or `mark_dirty()` for that target executes `LOCK TABLE outbox_active, dirty_set, receipt_terminal IN SHARE ROW EXCLUSIVE MODE` and holds it **until the business transaction commits**, freezing all writers and aborting sender `_result_batch()` (`lock_timeout = '1s'`) across every healthy target in the database. Furthermore, if two concurrent transactions already hold `ROW EXCLUSIVE` on `outbox_active` (from an initialized target `'a'`) and both enqueue to a newly added uninitialized target `'c'`, upgrading `ROW EXCLUSIVE -> SHARE ROW EXCLUSIVE` causes an immediate **AB-BA deadlock (`40P01`)**.
  2. **Deferred `_quota_release` over-reserves DB-wide quota in `_admit()` (`sql/config.sql:57-67`, `src/quota.rs:186-199`)**: `quota_release()` defers `fetch_sub` until `COMMIT`. When target reservation fails (under `fail_open_resync` or `evict_oldest_applied`), line 60 (and line 66 on retry) leaves DB-wide `COUNTERS[''].used` inflated by `n` (or `2n`!) in shared memory until the business transaction commits. Repeated failed enqueues in an open transaction can starve all healthy targets in the same database.
  3. **Synchronous 10,000-row `_trim_applied` inside business DML (`sql/config.sql:61-67`, `sql/sender.sql:133-141`)**: Under `evict_oldest_applied`, `_admit()` calls `_trim_applied(t, 10000)` inside the business transaction, deleting up to 10,000 rows even when 1 slot is needed and holding global ACK lock `pg_advisory_xact_lock(1970651255, 0)` until business `COMMIT` (blocking all sender ACKs across all targets and triggering a thundering herd because freed credits are only visible to other sessions after commit).
  4. **Per-row `terminal_partition_counts` trigger amplification (`sql/config.sql:157-178`)**: `account_terminal_state` is a `FOR EACH ROW` trigger executing `_count_terminal()` (`INSERT ... ON CONFLICT DO UPDATE` / `UPDATE`) and two `_quota_state()` C calls *for every single row* inserted or deleted from `receipt_terminal`. A 10,000-row `_clean()` or `_trim_applied()` sweep executes 10,000 sequential updates against the same `(day, target)` row in `terminal_partition_counts`, generating massive dead-tuple churn and bottlenecking B03 cleanup throughput.
- **Required Fix**:
  - Initialize new target quota scopes inside `configure_target()` / `_new_target()` (or seed an atomic `0` counter immediately for freshly created targets with zero rows) instead of forcing business DML transactions to acquire `SHARE ROW EXCLUSIVE` on all queue tables; ensure `_quota_init()` on restart runs under a canonical lock order that never upgrades from `ROW EXCLUSIVE`.
  - Add an immediate in-place undo helper (`_quota_unreserve`) for uncommitted same-statement failed reservations in `_admit()` (or perform atomic reserve-both / rollback-first in a single C call `_quota_reserve_pair(db, target, n, b, r)`), avoiding deferred over-reservation of `''`.
  - Bound `_trim_applied` to `least(greatest(r, 64), 1000)` and avoid holding global ACK lock `1970651255` across arbitrary business transaction lifetimes (e.g., perform proactive background trimming in `_clean()` whenever usage exceeds a high-water mark, or trim only using row-level `FOR UPDATE SKIP LOCKED` without `1970651255` once `terminal_partition_counts` uses set-based aggregation).
  - Replace the `FOR EACH ROW` `terminal_partition_counts` update with statement-level transition tables (`FOR EACH STATEMENT REFERENCING NEW TABLE / OLD TABLE`) or aggregate deltas once per `(day, target)` inside `_finish()`, `_clean()`, and `_trim_applied()`.

#### F-19: `auto_bootstrap_cache` Permanent `resync_required` and Mode-Switch Lockout

- **Severity**: P1 (High — Broken Alerting & Operational Transition Failure)
- **Locations**: `sql/sender.sql:8`, `src/install.lua:10-14`, `src/delivery.rs:446-449`, `sql/config.sql:118-123`
- **Mechanism**:
  1. `_epoch()` (`sql/sender.sql:8`) unconditionally executes `resync_required = resync_required OR EXISTS(SELECT FROM target t WHERE t.name = runtime.target AND t.fence_mode = 'auto_bootstrap_cache')`. Every connection, pool resize, credential rotation, sender restart, or re-enable immediately sets `resync_required = true` even when Redis never lost the fence key (`install.lua` returns `1`). Consequently, after an operator rebuilds the cache, pauses, calls `acknowledge_resync(target)` (setting `resync_required = false`), and re-enables delivery, the very first `_epoch()` immediately flips `resync_required` back to `true`, making the flag permanently stuck on and useless for distinguishing genuine cache-cold events from normal operations.
  2. In `src/install.lua:10-14`, `auto_bootstrap_cache` rejects any existing fence value not matching `'^%d+:[%x%-]+:%d+$'`. Switching an existing target from `strict_persistent` (20-digit token `"00000000000000000005"`) to `auto_bootstrap_cache` returns `-1` (`fence_install`) indefinitely until an operator manually `DEL`s the Redis key.
- **Required Fix**:
  - Remove the unconditional `resync_required` set from `_epoch()`. Instead, propagate whether `install.lua` actually bootstrapped a missing key (`ok == 2`) in `Reply::Connected`, and set `runtime.resync_required = true` durably in PostgreSQL only when `ok == 2` occurs on a target that has previously served writes (`writer_epoch > 0` or `total_applied > 0`) — plus on `fail_open_resync` overflow as already done.
  - Document explicitly or handle transitioning between `strict_persistent` (20-digit decimal) and `auto_bootstrap_cache` tokens in `install.lua` (e.g., after a confirmed paused/sealed transition, allow `auto_bootstrap_cache` to supersede a legacy 20-digit token cleanly, or validate and surface a dedicated diagnostic code).

#### F-20: Missing Latch Wakeups on Seal and Sender Exit

- **Severity**: P1 (High — Control-Plane Latency & Spec Contradiction)
- **Locations**: `sql/sender.sql:26-31, 444`, `src/worker.rs:984-988`, `docs/design/pg_redis_async.md:136`
- **Mechanism**:
  - Neither `_seal()` (`sql/sender.sql:26-28`) nor `_db_seal()` (`sql/sender.sql:29-31`) calls `PERFORM _track('@control', 0)` (or `_track('@ack', 0)`). Because `at_xact()` (`src/lib.rs:197`) only calls `shared::changed()` when `!s.rows.is_empty()`, sealing commits never increment `hot.change` or wake waiters.
  - Likewise, when `redis_async_sender` finishes and releases its advisory lock (`src/worker.rs:984-988`), it does not call `shared::changed()`.
  - As a result, `wait_quiescent()` and `wait_worker_stopped()` sleep up to the 1,000ms fallback timeout (`sql/sender.sql:444`) instead of waking immediately, contradicting `docs/design/pg_redis_async.md:136`.
- **Required Fix**:
  - Convert `_seal()` and `_db_seal()` to call `PERFORM _track('@control', 0)` when `FOUND` (updating `sealed`), and invoke `shared::changed()` right before `redis_async_sender` exits after releasing its session advisory lock.

#### F-21: Wire, Lua, Plan, and Redis 6.0 Compatibility Bugs

- **Severity**: P1 (High — Silent Stale-Write Skip, Plan Rejections & Version Regression)
- **Locations**: `src/apply.lua:12, 18`, `src/plan.rs:189, 241-244, 252, 266-267`, `README.md:85`
- **Four Defects**:
  1. **`min_version` leading-zero bug (`src/apply.lua:12`, `src/plan.rs:241-244`)**: `plan.rs` strips leading zeros from incoming `version` (`"00010"` -> `"10"`), but `apply.lua:12` compares `#old > #version` directly against Redis `old` without stripping leading zeros from `old`. If Redis holds `"00005"` (accepted by line 11's `^%d+$`), `#old` (5) > `#version` (2), so `apply.lua` falsely skips the newer version `"10"` and returns `3` (silently marking the receipt `applied` without updating Redis).
  2. **Unchecked `tail.len() > 512` compiler/Lua mismatch (`src/plan.rs:189`, `src/apply.lua:18`)**: `plan.rs` checks `self.ops >= 512` (operation count) rather than `tail.len() > 512`, while `apply.lua:18` rejects `n > 512` with `PGRA_INVALID_PLAN`. Any single `hset`/`zadd` with >256 entries (`tail.len() > 512`) or `sadd`/`hdel`/`srem`/`zrem` with >512 items compiles cleanly in Rust, consumes a Redis RTT, and fails with `plan_schema_invalid`.
  3. **Silent Redis 6.2+ minimum version requirement (`src/plan.rs:252`)**: `Op::Set` with `Expiry::Absolute` emits `SET key val PXAT <unix_ms>`. `SET ... PXAT` requires **Redis 6.2+**; on Redis 6.0 and earlier it fails with `ERR syntax error` -> `Failure::Event("redis_arguments")` and dead-letters, contradicting `README.md:85` ("no Redis server version gate; compatibility follows `redis-rs`").
  4. **`Op::JsonSet` sub-path strips existing key TTL (`src/plan.rs:266-267`)**: `Op::JsonSet` with `path != "$"` and `Expiry::None` still emits `PERSIST`, silently stripping TTL from the enclosing JSON key whenever a consumer updates a single sub-path.
- **Required Fix**:
  - In `apply.lua:12`, normalize `old = string.gsub(old, '^0+', ''); if old == '' then old = '0' end` before length/lexicographical comparison.
  - In `plan.rs:189`, check `tail.len() > 512` (returning `plan_limit_exceeded`) so Rust and Lua enforce the exact same argument cap (or chunk large `HSET`/`SADD`/`ZADD` operations cleanly).
  - For `Op::Set` with `Expiry::Absolute`, either explicitly document Redis 6.2+ as the minimum supported version when using `Expiry::Absolute`, or preserve Redis 6.0 compatibility via `SET` + `PEXPIREAT` (or server-capability detection).
  - Support explicit TTL preservation (`{"kind":"keep"}`) or avoid emitting `PERSIST` unintentionally on `JsonSet` sub-path updates unless explicitly requested.

#### F-22: Delivery Classification, Pool Error Erasure, Stale DNS, and Credential Bugs

- **Severity**: P1 (High — False Target Outages, Misleading Diagnostics & Slow Failover)
- **Locations**: `src/delivery.rs:155-174, 226-244, 269-309, 593-596`
- **Four Defects**:
  1. **False-positive `"OOM"` substring match (`src/delivery.rs:228-243`)**: `text.contains("OOM")` matches benign error messages containing `"room"`, `"bloom"`, `"zoom"`, `"broom"`, or RedisBloom error strings, falsely classifying deterministic event errors as `Failure::Target("oom")` and tearing down a healthy pool.
  2. **`bb8::Pool::get()` error erasure (`src/delivery.rs:593-596`)**: `.map_err(|_| Failure::Target("pool_checkout_timeout"))` collapses `bb8::RunError::User(e)` into `"pool_checkout_timeout"`, hiding real `fenced`, `auth`, `acl`, `tls_verify`, `eviction_policy`, and `connect` failures whenever `min_pool_size = 0` or the pool opens new connections on demand.
  3. **Stale 30s DNS cache across connection failures (`src/delivery.rs:269-309`, `src/worker.rs:348, 371-379`)**: `Resolver` caches resolved addresses for 30s and is reused across `Peer::reset()` without invalidation on failure. After a DNS endpoint failover (ElastiCache, Kubernetes Service, ALB/NLB), the sender continues dialing the dead IP for up to 30 seconds.
  4. **Credential validation and digest delimiter gaps (`src/delivery.rs:155-174`)**: Line 156 accepts empty `password` when `client_certificate`+`client_key` are present even if `t.tls == "disabled"`, silently skipping both mTLS and `AUTH`; lines 170-174 concatenate `password`, `client_certificate`, `client_key`, and `pem` into SHA-256 without delimiters.
- **Required Fix**:
  - Match target error codes (`OOM`, `NOPERM`, `READONLY`, `LOADING`, etc.) on RESP error prefix or token boundaries (e.g., ASCII word boundaries), never arbitrary substrings.
  - Match `bb8::RunError::User(e) => Err(e)` vs `bb8::RunError::TimedOut => Err(Failure::Target("pool_checkout_timeout"))`.
  - Add `Resolver::invalidate()` and invoke it on `Peer::reset()` / `Reply::Connected(Err(_))` / target failures.
  - Reject `client_certificate`/`client_key` (or empty `password` without TLS) when `tls == "disabled"`, and separate all fields in the material digest with length prefixes or `\0` delimiters.

#### F-23: Projector Upgrade Breakage and Runtime Lifecycle Bugs

- **Severity**: P1 (High — Upgrade Breakage, Stuck Telemetry, Poison Blame & Resource Leaks)
- **Locations**: `sql/sender.sql:74`, `src/worker.rs:197-207, 442, 599-605, 686-688, 853-899, 943-974`, `src/quota.rs:12, 80-84`, `src/shared.rs:7, 48-56`, `src/io.rs:124, 158-165`
- **Six Defects**:
  1. **Unannounced projector upgrade breakage (`sql/sender.sql:74`)**: `_evaluate()` unconditionally rejects any projector whose `proconfig` lacks a pinned `search_path`, breaking pre-`0.2.0` upgraded projectors at runtime (`projector_sql_error` -> `dead`) with no check during `ALTER EXTENSION UPDATE` and no compatibility transition notice.
  2. **Stuck `in_flight = true` across generation changes (`src/worker.rs:599-605, 686-688`)**: A reply arriving after `t.generation` changed hits `continue` without clearing `flying`, and `Peer::reset()` at line 687 never calls `flying(t, false)`, leaving `stats().in_flight = true` while idle until the next job completes.
  3. **`project_batch()` outer `tx()` abort poisons all batch identities (`src/worker.rs:442`)**: If the `project_batch()` SPI transaction fails outside `_evaluate`'s `EXCEPTION` block (e.g., `lock_timeout` or transient PG error), line 442 maps `None` to `vec![Err("projector_timeout"); raw.len()]`, burning `event_attempts` toward `dead` on every healthy key in the batch instead of backing off transiently.
  4. **N+1 SPI commits for local noops and projection/compile errors (`src/worker.rs:853-899`)**: Each local noop and each projection/compile error runs its own `_result_batch` transaction, multiplying SPI commits, `runtime` dead tuples, and `total_batches` counts by up to `batch_keys` (32×).
  5. **Stale `hot.dirty` on graceful drain (`src/worker.rs:943-974`)**: When `hot.drain` is set and `pending.is_empty()`, the sender `break`s at line 944 before updating `hot.dirty` at line 970, leaving a drained idle DB marked `dirty = true` so the launcher immediately schedules another rotation churn cycle.
  6. **Unreclaimed shared-memory tables & `Io::drop` channel risk (`src/quota.rs:12`, `src/shared.rs:7`, `src/lib.rs:44`, `src/io.rs:124, 158-165`)**: `quota::INDEX` (4,096 scopes), `shared::HOT` (64 DBs), and `REG.slots` (64 DBs) are append-only and never reclaim entries for dropped databases or recreated extensions, permanently exhausting slots over long postmaster lifetimes. In `src/io.rs:124, 158-165`, `results.send()` is a blocking `SyncSender` call inside Tokio's event loop, and `Io::drop` calls `thread.join()` before dropping `self.rx`, risking a shutdown deadlock if `results` ever fills.
- **Required Fix**:
  - Check existing registered projectors in `0.0.2--0.2.0.sql` (fail or warn explicitly if unpinned, or document mandatory pre-upgrade `ALTER FUNCTION ... SET search_path = ...`).
  - Clear `flying(t, false)` in `Peer::reset()` and whenever a stale-generation reply removes the last job for a target.
  - On `project_batch()` returning `None` (outer SPI abort), treat it as transient worker backoff (`p.delay()`) without incrementing `event_attempts`.
  - Accumulate all local noops and local errors from one batch into a single `_result_batch()` SPI call per sweep.
  - Update `hot.dirty` accurately before exiting on `hot.drain`, and add reclamation for dropped DB OIDs/extension OIDs in `REG`/`HOT`/`quota::INDEX` (plus non-blocking/bounded-safe shutdown in `Io::drop` by dropping `rx` or using an async/unbounded-on-shutdown drain).

#### F-24: Observability Cleanup and Test/Benchmark Harness Defects

- **Severity**: P2 (Medium — Broken Existing Test, Invalidated B01 Pipeline Benchmark & Minor Observability Drift)
- **Locations**: `tests/boundaries.py:179-188`, `tests/proxy.py:67-105`, `tests/review.py:61-71, 254-259`, `tests/benchmarks.py:129-143`, `sql/storage.sql:116`, `sql/sender.sql:45-57, 120, 132, 135, 479, 483`, `src/worker.rs:84-98`
- **Defects**:
  1. **Broken existing test `tests/boundaries.py:179-188`**: `demo.partial` is registered with the new default `digest_mode = 'none'`, so replacing its body succeeds instead of failing; `eventually(event_attempts > 0)` will hang until timeout unless the test enables `set_projector_guard('partial', 'v1', 'canonical')`.
  2. **`tests/proxy.py:67-105` defeats B01 pipeline RTT measurements**: `Relay.serve()` processes one RESP command at a time (`read req -> sleep delay -> forward -> read reply -> sleep delay -> send`). Under `benchmarks.py` B01 (`relay.delay = rtt_ms / 2000`), a 32-key pipeline over one connection incurs **32× the configured RTT**, serializing the pipeline and invalidating B01 latency/throughput measurements at `rtt_ms = 10`.
  3. **`tests/review.py` assertion gaps**: In R06 (`tests/review.py:63-70`), `event_attempts == 0` is queried immediately upon `relay.hit.wait()` (when the proxy writes the error bytes, before the sender finishes `_result_batch`), creating a race that can pass even if `event_attempts` is later incremented. In R10 (`tests/review.py:254-259`), `cache_cold_events` asserts `is not None` instead of `>= 1`, and `acknowledge_resync()` + re-enable is never tested (masking [F-19](#f-19-auto_bootstrap_cache-permanent-resync_required-and-mode-switch-lockout)).
  4. **`tests/benchmarks.py:134-142` B02 contention hazard**: 32 concurrent writers all run `UPDATE demo.item SET v=%s WHERE k = ANY(%s)` on the identical 100 rows without ordering, causing PostgreSQL row-lock contention/deadlocks (`40P01`) that terminate writer threads (`break` on exception at line 210) before measuring target hot-key throughput.
  5. **Dead/minor SQL & logging artifacts**: `runtime.total_clean_deleted` (`sql/storage.sql:116`, `sql/pg_redis_async--0.0.2--0.2.0.sql:24`) is never written (`stats()` reads ephemeral shmem instead); `_result()` (`sql/sender.sql:132`) omits `created_at` so `lat` is `NULL` and falls into `ack_gt_1s`; `_trim_applied` has an unused `retention_floor` variable (`sql/sender.sql:135`); `_take_batch` duplicates `exclude` and `NOT EXISTS` filters twice (`sql/sender.sql:45-57`); `warn_limited` (`src/worker.rs:84-98`) still shares one 30s throttle across all distinct messages.

### 7.3 Additional Mandatory Regression Tests (`R12`–`R18`)

Add and execute these regressions alongside `R01`–`R11` and `B01`–`B06` before releasing `0.2.0`:

| ID | Targets | Scenario | Pass Criterion |
| --- | --- | --- | --- |
| **R12** | F-15 | Start PostgreSQL with `shared_preload_libraries='pg_redis_async'`, empty `databases`, unset `maintenance_database`; run `CREATE DATABASE` | `CREATE DATABASE` succeeds immediately; launcher holds no session on `template1` and does not crash-loop when allowlist contains a not-yet-created DB. |
| **R13** | F-16 | Upgrade `0.0.1 -> 0.0.2 -> 0.2.0` with retained terminal receipts and `resync_state`, then `pg_dump` and `pg_restore` into a fresh DB | `extconfig` matches fresh `0.2.0` exactly; `terminal_partition_counts` and `resync_state` are empty after restore; `_quota_init()` reports `applied = 0, retired = 0`. |
| **R14** | F-17 | Hold a >1.5s read transaction on `receipt_terminal` during partition rollover (simulated UTC day boundary) and during expired partition drop | `_result_batch` does not fail with `23514` or `55P03`; midnight boundary inserts land in the matching partition without aborting applied ACKs. |
| **R15** | F-18 | Add a new target `'c'` while active transactions hold `enqueue('a')`; run `fail_open_resync` loop in one open tx while another session enqueues to healthy `'b'`; trigger `evict_oldest_applied` while holding tx open >1.5s | Zero `40P01` deadlocks, zero cross-target `SHARE ROW EXCLUSIVE` stalls, zero DB-wide over-reservation starving `'b'`, and zero sender `1970651255` `lock_timeout` aborts. |
| **R16** | F-19, F-20 | Under `auto_bootstrap_cache`: rebuild, pause, `acknowledge_resync()`, re-enable without Redis restart; also switch a target from `strict_persistent` to `auto_bootstrap_cache`; measure `wait_quiescent` / `wait_worker_stopped` wakeup latency | `resync_required` stays `false` across normal reconnects/re-enables and flips `true` only on actual missing-fence bootstrap (`ok == 2`); `wait_quiescent` / `wait_worker_stopped` wake via latch (<50ms) rather than 1,000ms fallback. |
| **R17** | F-21, F-22 | Test `min_version` against Redis key `"00005"` with incoming `"10"`; compile `hset` with 257 fields; inject `"ERR bloom filter error"` and on-demand `min_pool_size=0` `fenced`/`auth` failure; verify DNS failover after IP change | `min_version` updates `"00005"` -> `"10"`; >512 args rejected locally as `plan_limit_exceeded`; `"bloom"` is not classified as `oom`; `bb8::RunError::User` preserves exact error code; DNS cache invalidates on target error. |
| **R18** | F-23, F-24 | Trigger generation change while a job is in flight; trigger outer `project_batch` abort; verify `boundaries.py` with explicit `canonical` guard; run B01 with non-serializing RTT emulation | `stats().in_flight` resets to `false`; outer SPI abort does not increment `event_attempts`; `boundaries.py` passes; B01 pipeline incurs ~1 RTT per multi-key batch rather than N serial RTTs. |


## 8. Source Remediation Map (Implementation, Not Verification)

Sections 1–7 remain the dated review baselines. This section maps their required
behavior to the revised source. No build, lint, regression, upgrade, or benchmark
has been run for this revision. A source mapping is not an acceptance result.

| Findings | Owning implementation | Required regression entry |
| --- | --- | --- |
| F-01 | `sender.sql::_take_batch` excludes only older live revisions; replay only the active revision | `007_review_contracts.sql`, real revision delivery in `boundaries.py` |
| F-02/F-18 | atomic CAS admission with post-reservation limit recheck; short recovery barrier; configuration-time scope initialization; immediate unreserve; target-local 64–1,000-row overflow trimming; statement transition-table accounting | `review.py`, `review_followup.py::quotas`, `008_review_followup.sql` |
| F-03 | continuous I/O thread, multi-identity pipelining, flat RESP, adaptive cleanup/UTC partitions and cardinality-bounded dirty set | native tests, real batch/dirty cases, B01–B06 |
| F-04 | SPI outcomes and bounded local delay; credential cache only after committed generation match; outer projection abort does not blame keys | `review.py`, `review_followup.py::runtime`, native I/O panic/shutdown tests |
| F-05/F-15 | launcher uses a database-free backend/shared-catalog scan and recovery API; per-DB backoff resets only on reload/start | `review_followup.py::launcher_startup`, `topology.py`, allowlist regressions |
| F-06/F-22 | token-boundary error matching, deterministic event allowlist, infrastructure defaults, User pool error preservation; resolver invalidation and length-tagged credential digest; reject mTLS with plain TCP | native delivery tests, `review.py`, pool/DNS tests in `review_followup.py` |
| F-07 | dedicated Tokio thread, cached TLS/capabilities/DNS, no checkout fence RTT, fence-only pause connection; Peer owns cancel-on-drop task handles | native I/O tests, hostname/min=4/RTT pool regressions |
| F-08/F-16 | preserved safe seals, offline no-writer stop, queued/dead additive upgrade, exact config-only dump set in both install paths | pgTAP, `upgrade.py/sql`, upgraded-database dump/restore |
| F-09 | READ ONLY projection batch, timeout RAII, pinned search_path and structured error codes; explicit canonical guard | `review.py`, `boundaries.py` |
| F-10/F-19 | strict/best-effort/disabled checks, persistent/cache modes, bootstrap witness surviving reply loss, durable deduplicated resync, sealed legacy-token transition, 0400/symlink/password-only/mTLS materials | managed-cache, negative client-certificate and `cache_and_waits` tests |
| F-11 | graceful work-aware drain; dirty hint re-probed before yield; idle probes cannot evict a busy worker when no dirty DB is waiting | six-DB/two-sender and one-slot topology regressions |
| F-12 | explicit actor/privacy modes, role-name policies, configurable sender/read grants, sanitized monitoring and secret wiping | permissions/identities/pgTAP |
| F-13 | plan vocabulary, version guard, configurable limits and live/cumulative metrics; local outcomes aggregate into one ACK transaction and one runtime update | compiler/real-wire/monitoring cases |
| F-14 | current contract, bilingual README, testcase-only acceptance document and generated additive SQL synchronized | review required on every future API/schema change |
| F-17 | one terminal timestamp; standalone/ATTACH preparation; independent NOWAIT partition maintenance; no ACK parent ACCESS EXCLUSIVE DDL | `review_followup.py::partitions`, `008_review_followup.sql` |
| F-20 | seal/db-seal track commit changes; sender releases advisory ownership then signals waiters on exit | `review_followup.py::cache_and_waits` |
| F-21 | normalize both decimal values; Rust/Lua 512-argument cap; absolute SET + PEXPIREAT; explicit keep/persist and sub-path TTL preservation | native compiler cases, real wire cases and Redis 6.0 B fixture |
| F-23 | upgrade projector preflight; clear stale in-flight flags; transient outer SPI abort; batch local ACKs; accurate drain hint; DB/extension shared-slot reclamation; async result backpressure with close-before-join | upgrade, runtime/resource-lifetime and native I/O tests |
| F-24 | explicit canonical test, full-duplex propagation emulator, committed-error assertions, cold-event/re-enable assertions, sharded hot-key load, meaningful timing buckets and warning throttles per diagnostic | `boundaries.py`, `proxy.py`, `review*.py`, `benchmarks.py` |

Partition removal uses a separate, opportunistic NOWAIT maintenance transaction.
It is deliberately outside `_result_batch` and row `_clean`: a reader delays
whole-partition removal while bounded row cleanup and ACKs continue. This is the
SPI-compatible maintenance choice instead of requiring top-level transaction
control for concurrent detach; continuous readers can defer whole-partition DROP.

B01–B06 drivers record workload, architecture/execution mode, full-duplex delay,
latency, PostgreSQL/Redis CPU, WAL, storage/cleanup samples and baseline context.
B06 registers the requested fan-in before resuming delivery, and can compare
latch waits with exact-receipt 10ms polling on an independent unextended-postmaster
baseline. Live DNS resolvers stay single-flight per runtime slot across target
replacement, and SIGHUP reloads referenced credential material. A short run cannot
qualify the 1h/24h equilibrium cases or the native/emulated Linux matrix. DNS
failover needs the private Linux `libnss-wrapper` fixture; absence is reported as
unexecuted. The acceptance document remains the release gate, with no automatic
performance-pass inference.

---

## 9. Second-Round `0.2.0` (`affa437`) Audit & Remaining Defects

Static code audit of `0.2.0` HEAD `affa437` (`fix: complete design review lifecycle, quota and delivery contracts [skip ci]`), cross-checked against `pgrx-pg-sys 0.20.1` bindings for PostgreSQL 15–19. No compilation, unit tests, integration tests, or benchmarks were executed during this review; findings below are statically verified from source, SQL, and test scripts.

### 9.1 Remediation Status of Round-1 Findings (`F-15`–`F-24`)

| ID | Round-2 Status in `affa437` | Summary of Verification & Residual Gaps |
| --- | --- | --- |
| **F-15** | **Regressed (PG15–17)** | Launcher no longer connects to `template1` or any database, unblocking `CREATE DATABASE`. However, `database_catalog()` calls `pg_sys::GETSTRUCT(tuple)` as a function, which only exists in PG18–19 bindings and fails to compile on PG15–17 ([F-25](#f-25-pg1517-compilation-failure-in-database-free-launcher-pg_sysgetstruct)). |
| **F-16** | **Resolved** | `scripts/generate_upgrade.py` regenerates `sql/pg_redis_async--0.0.2--0.2.0.sql` excluding `terminal_partition_counts` and `resync_state` from `pg_extension_config_dump`; `tests/upgrade.py` and `tests/upgrade.sql` cover `extconfig` parity and upgraded `pg_dump`/`pg_restore`. |
| **F-17** | **Resolved** | `_finish` samples one timestamp and passes it to `_finish_at`; `_ensure_terminal_partition` creates a standalone table with `LIKE ... INCLUDING ALL` plus `CHECK` and runs `ATTACH PARTITION`; `_maintain_partitions` runs in a separate `NOWAIT` transaction. Statement-level transition-table triggers (`sql/config.sql:215-217`) are valid on partitioned tables in PG15–19. |
| **F-18** | **Partially Resolved** | Rebuild lock scope, deferred release accounting, and per-target trim isolation were reworked, but two severe issues remain: false admission rejections in `quota_reserve()` under concurrent uncommitted delete credits ([F-26](#f-26-false-admission-rejections-in-quota_reserve-under-concurrent-uncommitted-credits)), and same-target today-partition ledger lock contention plus missing DB-wide fallback in `evict_oldest_applied` ([F-29](#f-29-evict_oldest_applied-same-target-ledger-lock-contention-and-missing-db-wide-fallback)). Also note pre-commit scope leak and `terminal_bytes < 256` truncation ([F-31](#f-31-pre-commit-quota-scope-leak-truncating-terminal_bytes-and-deferred-target-poll-delay)). |
| **F-19** | **Resolved** | `src/install.lua` writes `{fence}:cold` alongside bootstrap, `_connected()` deduplicates via `runtime.cache_bootstrap`, and `strict_persistent` -> `auto_bootstrap_cache` accepts sealed 20-digit decimal tokens without false cold alerts. |
| **F-20** | **Partially Resolved** | Seal/stop latch wakeups and `wait_quiescent`/`wait_worker_stopped` registration are wired, but a concurrent `request_worker_start()` racing with a stopping sender can be overwritten by `s.stopped = true` ([F-28](#f-28-lost-request_worker_start-race-on-concurrent-sender-stop)). |
| **F-21** | **Resolved** | `src/apply.lua` normalizes leading zeros on `old` and enforces `0 <= n <= 512`; `src/plan.rs` checks `tail.len() > 512`, emits `SET` + `PEXPIREAT` for `Expiry::Absolute`, supports `Expiry::Keep`/`Expiry::Persist`, and preserves sub-path TTL for `JsonSet` with `Expiry::None`. |
| **F-22** | **Resolved** | `error_token()` enforces ASCII word boundaries; `apply_batch` preserves `bb8::RunError::User(e)`; per-slot persistent DNS resolvers with `Resolver::invalidate()` handle failover; `material()` rejects mTLS with `tls == "disabled"` and length-prefixes digest fields; `Target::valid()` validates sender metadata. |
| **F-23** | **Resolved** | Upgrade projector preflight, stale `in_flight` reset, transient outer SPI abort retry, batched local ACKs, `_has_work()` drain probe, DB/extension shared-slot reclamation (`quota.rs`/`shared.rs`), and async result channel with `rx.close()` before join (`src/io.rs`) are in place. Minor deferred-target poll delay remains ([F-31](#f-31-pre-commit-quota-scope-leak-truncating-terminal_bytes-and-deferred-target-poll-delay)). |
| **F-24** | **Partially Resolved** | `boundaries.py`, full-duplex delay proxy, and sharded hot-key workload were updated, but `tests/review.py` has a guaranteed mTLS cert/key mismatch failure ([F-27](#f-27-guaranteed-mtls-test-failure-from-certkey-mismatch-in-testsreviewpy)), plus polling/path/coverage defects remain across `tests/review.py`, `tests/benchmarks.py`, and `tests/review_followup.py` ([F-30](#f-30-test-and-benchmark-harness-races-and-coverage-gaps)). |

### 9.2 Newly Identified & Remaining Defects (`F-25`–`F-31`)

#### F-25: PG15–17 Compilation Failure in Database-Free Launcher (`pg_sys::GETSTRUCT`)

- **Severity**: **P0 (Build Blocker for PG15–17)**
- **Location**: `src/worker.rs:397`
- **Problem**: `database_catalog()` reads `pg_database` tuples via `pg_sys::GETSTRUCT(tuple).cast::<pg_sys::FormData_pg_database>()`. PostgreSQL 18 converted `GETSTRUCT` from a `#define` macro to a `static inline` function, so `pgrx-pg-sys 0.20.1` emits `pub fn GETSTRUCT` only in `pg18.rs` and `pg19.rs`. On PG15, PG16, and PG17, only the macro `pg_sys::GETSTRUCT!` exists, breaking compilation across three of the five declared PostgreSQL major versions. All other `pg_sys::*` calls in `src/` exist across PG15–19.
- **Required Fix**: Replace `pg_sys::GETSTRUCT(tuple)` with the portable macro `pg_sys::GETSTRUCT!(tuple).get()` (matching `pgrx`'s own wrapper usage) or portable tuple-header offset arithmetic (`((*tuple).t_data.cast::<u8>()).add((*(*tuple).t_data).t_hoff as usize)`), and keep PG15–17 compilation covered in CI.

#### F-26: False Admission Rejections in `quota_reserve` Under Concurrent Uncommitted Credits

- **Severity**: **P0 (Critical Concurrency Correctness)**
- **Location**: `src/quota.rs:191-223`
- **Problem**: After each dimension passes its CAS against `limits[n].saturating_add(credits[n])`, lines `209-223` unconditionally reload `current_limits` and check `c.used[n].load(SeqCst) > current_limits[n].saturating_add(credits[n])` (line `218`), even when `current_limits[n] == limits[n]`. Whenever another session concurrently holds uncommitted delete credits (`evict_oldest_applied` or `retire_receipts`) or a transaction-local limit increase (`LOCAL.limits`), global `c.used[n]` can legitimately exceed shared `c.limits[n]` until that session commits. If that happens between an unrelated writer's CAS (line `192`) and its re-check (line `218`), the unrelated writer (`credits[n] == 0`) sees `c.used[n] > current_limits[n]`, rolls back its valid reservation, and falsely returns `false` (raising `53000` or triggering `fail_open_resync`).
- **Required Fix**: Record each dimension's post-CAS value `after[n] = prev + values[n]` returned by `fetch_update`, and revalidate only against `after[n] > current_limits[n].saturating_add(credits[n])` (or skip rollback when `current_limits == limits` so no limit decrease occurred).

#### F-27: Guaranteed mTLS Test Failure from Cert/Key Mismatch in `tests/review.py`

- **Severity**: **P0 (Verification Blocker)**
- **Location**: `tests/review.py:510-513`
- **Problem**: `mutual_tls()` assigns `(tls / "server.crt").read_text()` to `client_certificate` while pairing it with `(tls / "client.key").read_text()` for `client_key` instead of `tls / "client.crt"` (generated in `tests/integration.py:254-271`). `rustls::ClientConfig::with_client_auth_cert` (`src/delivery.rs:254`) rejects the mismatched key pair, failing line `518` unconditionally before any negative mTLS subcase runs.
- **Required Fix**: Load `(tls / "client.crt").read_text()` at `tests/review.py:511`.

#### F-28: Lost `request_worker_start()` Race on Concurrent Sender Stop

- **Severity**: **P1 (Liveness / Control-Plane Wedge)**
- **Location**: `src/worker.rs:690-693, 1147-1152`; `src/lib.rs:193-203`
- **Problem**: The sender snapshots `cfg` (`desired == "stopped"`) at `src/worker.rs:693`. If an operator commits `request_worker_start()` before the sender exits at line `1148`, `at_xact()` (`src/lib.rs:193-203`) increments `hot.start` and sets `s.stopped = false`, which the exiting sender then unconditionally overwrites back to `s.stopped = true` at line `1149`. The database remains `desired = 'active'` in PostgreSQL while the launcher skips it at `src/worker.rs:243` indefinitely until another `request_worker_start()`.
- **Required Fix**: Capture `start_gen = hot.start.load(Ordering::Acquire)` before reading `_settings()` at line `690`. Inside `REG.exclusive()` at line `1148`, set `s.stopped = true` and `break` only if `hot.start.load(Ordering::Acquire) == start_gen`; otherwise keep running and `continue` to the next sweep.

#### F-29: `evict_oldest_applied` Same-Target Ledger Lock Contention and Missing DB-Wide Fallback

- **Severity**: **P1 (Concurrency / Overflow Contract Gap)**
- **Location**: `sql/config.sql:70-76, 165-185`; `sql/sender.sql:157-165`
- **Problem**:
  1. `_trim_applied(t, ...)` deletes from `receipt_terminal` inside the business transaction. The `AFTER DELETE` trigger (`_account_delete`, `sql/config.sql:180-185`) executes `UPDATE terminal_partition_counts ... WHERE day = a.day AND target = a.target` and holds the row lock until business `COMMIT`. When evicted rows belong to today's UTC partition and the business transaction stays open for >1s, same-target sender `_result_batch()` -> `_account_insert` (`ON CONFLICT (day, target) DO UPDATE` on `(today, t)`, `sql/config.sql:166-168`) fails with `55P03` under `lock_timeout = '1s'`.
  2. `_trim_applied` hard-filters `AND target = t` (`sql/sender.sql:161`). When the DB-wide terminal quota is exhausted under DB-wide `evict_oldest_applied`, a healthy target with zero applied rows of its own cannot evict another target's eligible applied rows and still fails with `53000`.
- **Required Fix**:
  1. Decouple hot `(today, target)` partition-count inserts from deletes (for example, append-only or bucketed delta rows compacted in `_clean` / `_maintain_partitions`, or separate positive/negative delta rows) so business-transaction evictions never block sender ACK inserts on the same `(day, target)`.
  2. When DB-wide reservation fails under DB-wide `evict_oldest_applied` and target-local eviction frees insufficient capacity, allow a bounded DB-wide eviction fallback across eligible targets (respecting each target's `minimum_retention` floor and `FOR UPDATE SKIP LOCKED`).

#### F-30: Test and Benchmark Harness Races and Coverage Gaps

- **Severity**: **P1 (Verification Reliability)**
- **Location**: `tests/review.py:263-268`; `tests/boundaries.py:18-22`; `tests/benchmarks.py:89, 104, 115`; `tests/review_followup.py:249-256, 644-675`
- **Problem**:
  1. `tests/review.py:263-268` evaluates `q("SELECT (limits#>>'{metrics,cache_cold_events}')::int ...") >= 1` inside `eventually()`. Because `eventually()` (`tests/boundaries.py:18-22`) does not catch `TypeError`, a `None` result before the 1s metered flush populates `metrics.cache_cold_events` aborts the test with `TypeError: '>=' not supported between instances of 'NoneType' and 'int'`.
  2. `tests/benchmarks.py:89, 104, 115` (`unextended_cluster()`) invokes bare `"initdb"` and `"pg_ctl"` instead of the resolved PostgreSQL `bin` directory used by `tests/integration.py`, breaking runs when `pg_config`'s bin dir is not on `PATH`.
  3. `tests/review_followup.py:249-256` only triggers eviction on disabled target `'review_trim'` while observing `'b'`, leaving same-target today-partition contention ([F-29](#f-29-evict_oldest_applied-same-target-ledger-lock-contention-and-missing-db-wide-fallback)) untested. Additionally, `on_demand_pool` (`tests/review_followup.py:644-675`) waits through two sequential 60–65s idle-reap windows (~130s per leg).
- **Required Fix**: Guard `None` (e.g., `coalesce(..., 0)`) in `tests/review.py:264-267`; pass the resolved PG binary path into `unextended_cluster()`; add same-target today-partition eviction and DB-wide fallback assertions ([R20](#93-additional-mandatory-regression-tests-r19r21)).

#### F-31: Pre-Commit Quota Scope Leak, Truncating `terminal_bytes`, and Deferred-Target Poll Delay

- **Severity**: **P2 (Operational Hygiene & Edge Cases)**
- **Location**: `sql/api.sql:45-48, 391`; `src/worker.rs:832-835`
- **Problem**:
  1. `configure_target()` calls `_quota_init($1)` -> `_quota_publish($1)` before `COMMIT` (`sql/api.sql:45-48`). If the transaction rolls back, the newly published shared scope stays occupied in `quota::INDEX` (cluster cap 4,096) until the extension or database is dropped.
  2. `quota_policy` permits positive `terminal_bytes` values in `1..255`, but `sql/api.sql:391` passes `least(q.terminal_rows, q.terminal_bytes / 256)` to `_quota_limits()`, silently truncating the effective terminal row limit to `0` and blocking all subsequent enqueues.
  3. `src/worker.rs:832-835` skips deferred (`p.defer`) targets without marking `due_work = true`, so a target whose short backoff expires can wait up to the 250ms idle wait instead of the 50ms active-work interval.
- **Required Fix**: Defer shared scope publication on `configure_target()` until commit or clean up uncommitted scopes on abort; reject `terminal_bytes < 256` in `quota_policy` / `configure_limits` (or compute `greatest(1, terminal_bytes / 256)`); set `due_work = true` (or bound `wait_io` to the earliest `p.defer` deadline) when skipping deferred targets.

### 9.3 Additional Mandatory Regression Tests (`R19`–`R21`)

| ID | Scenario | Must Pass |
| --- | --- | --- |
| **R19** | Compile and load on PG15, PG16, and PG17 (as well as PG18–19); run `mutual_tls()` with valid `client.crt`/`client.key` plus negative cert cases; run `managed_cache()` before first 1s metered flush and `unextended_cluster()` without `pg_ctl` on `PATH` | Clean PG15–19 build without `pg_sys::GETSTRUCT` errors; `mutual_tls()` passes positive and all negative mTLS assertions; zero `TypeError` on `cache_cold_events`; baseline cluster resolves PG binaries cleanly (covers `F-25`, `F-27`, `F-30`). |
| **R20** | Hold uncommitted delete credits or a transaction-local limit raise in session A while concurrent session B enqueues under tight quota; run `evict_oldest_applied` inside a >1.5s open business transaction evicting today's UTC partition rows on the *same* active target receiving sender ACKs; fill DB-wide terminal quota on target A and enqueue on target B (0 applied rows) under DB-wide `evict_oldest_applied` | Zero false `53000`/`fail_open_resync` rejections for session B; zero sender `55P03` ACK aborts on same-target today-partition eviction; target B reclaims eligible applied rows across targets and succeeds (covers `F-26`, `F-29`). |
| **R21** | Race `request_worker_start()` between sender `_settings()` (`desired = 'stopped'`) and sender exit; roll back repeated `configure_target()` calls; test `configure_limits` with `terminal_bytes < 256`; trigger short `p.defer` backoff on a single target | Sender stays active or restarts immediately without wedging `s.stopped = true`; rolled-back targets do not leak `quota::INDEX` slots; `terminal_bytes < 256` never silently sets terminal row cap to `0`; deferred target resumes at backoff expiry without waiting 250ms (covers `F-28`, `F-31`). |

---

## 10. Second-Round Remediation Map: Source and Test Requirements

This section maps changes after the `affa437` audit. It is **implementation
documentation, not an acceptance record**. At the user's request, no build,
lint, native/pgTAP/service execution, upgrade execution or benchmark was run.
Sections 1–9 retain the audited baselines, including their original findings.

| Finding | Source changes | Required execution |
| --- | --- | --- |
| F-25 | `worker.rs::database_catalog` uses pgrx's portable `GETSTRUCT!(tuple).get()` rather than the PG18+ function binding. | R19: existing PG15–19 × amd64/arm64 build/load matrix and launcher-startup service case. |
| F-26 | Production CAS admission is factored into `admission.rs`. It records the post-CAS value for each reserved dimension and revalidates those values after a possible limit decrease. A zero increment needs no capacity. Another transaction's subsequent private credit/limit raise does not retroactively reject this admission. | Native cases force the exact CAS/recheck interleaving, real decreases, partial undo, private credits and overflow. R20 `review_second_round.py::private_credits` exercises actual SQL deletes/replacements, private raises and rollback across sessions. |
| F-27 | `review.py::mutual_tls` pairs `client.crt` with `client.key`; missing, expired and untrusted cases remain separate. | R19: actual positive and negative mTLS connections. |
| F-28 | Sender captures `Hot.start` before reading `_settings`; under REG's exclusive lock it publishes stopped only if the captured start generation is still current. Otherwise it reads configuration again. | R21 `stop_start` replaces only the disposable fixture's settings function with an advisory-gated wrapper, commits start after the final stopped snapshot, releases the gate and requires delivery without another corrective start. |
| F-29 | ACKs update `terminal_partition_inserts`; deletions aggregate separately by `(day,target,fixed PGPROC slot)` in `terminal_partition_deletes`. `terminal_partition_counts` is their net-count view. Reconstruction and partition DROP consume net counts; partition cleanup removes both ledgers. Admission prioritizes local trim and, only for explicit DB eviction with continued DB pressure, uses the remaining shared 64–1,000-row budget across eligible targets with `SKIP LOCKED` and both retention floors. | R20 same-target today's-UTC ledger test holds business eviction >1.5s while an actual Redis reply produces an ACK; a separate DB-full/empty-target test protects other histories with floors. pgTAP checks bulk/state/delete/savepoint accounting; upgrade/restore checks both runtime streams remain excluded from config dumps. |
| F-30 | Cold-event polling coalesces absent metrics to zero. The benchmark baseline receives the resolved PG bin directory for initdb/start/stop and uses an independent subprocess PATH. On-demand pool cases hold the initial connection and force a second physical connection, avoiding two idle-reap windows. The proxy exposes actual held-request execution so a new fault cannot erase the previous release gate prematurely. | R19 and the R17 real on-demand connection cases. Baseline startup/shutdown must also work with no PostgreSQL binaries on PATH. |
| F-31 | New target scopes register transaction/subtransaction ownership before publication; abort releases reservations then reclaims only the matching generation. SQL API and storage reject terminal byte capacity below 256. Deferred peers stay due and bound their next wait by both the active 50ms interval and earliest defer deadline. | R21 top-level and repeated savepoint rollback/reuse; byte boundary and privileges in `009_second_round.sql`; lone-target outer-SPI abort case observes sweep gaps and unchanged event attempts. |

Two additional gaps were found while following these paths:

- `configure_limits` previously read `_limits` before an UPSERT could serialize
  concurrent administrators, allowing partial updates to overwrite another
  field. It now locks `database_control` before reading/merging, as the other
  admin setters do. Ordinary admission takes no such lock.
  `configuration_serialization` holds the first admin transaction, blocks the
  second, then requires both distinct field updates to survive.
- Matching `bb8::RunError::User` alone does not cover bb8's background connection
  creation path. The manager now latches the first sanitized physical-connect
  error and notifies waiting checkouts; the checkout races that notification
  with pool acquisition. Pending physical connects also race this notification:
  pool close drops old-generation TCP/TLS waits before a driver exists, while
  DNS keeps its one per-slot blocking job. The error remains tied to this fenced
  pool generation. Native notification/cancellation tests and real auth/fence
  failures exercise this path without changing Redis's reply rules.

The deletion ledger is bounded by retained UTC partitions × target names ×
PostgreSQL fixed process slots, rather than an append-only transaction/PID log.
Tuple reuse occurs after the old backend exits and its transaction ends. A
partition's count view is read while maintenance owns the parent/child locks
before releasing quota and deleting ledger rows. Busy parents still postpone
whole-partition DDL; this round does not change the NOWAIT tradeoff.

The 500ms projection batch budget is explicitly a **soft dispatch budget**:
checked before each identity, while a started identity retains its configured
per-identity timeout. Deferred tails are not poison attempts. This clarification
preserves the configurable per-identity timeout up to 5s; it is not a hard
500ms cap on total SPI wall time.

The additive migration generator includes the split runtime ledgers and view,
new internal C entry points, minimum-byte preflight and authoritative API/trigger
definitions. It preserves the exact portable configuration dump set. Execution
of that migration, callback concurrency, every declared PG major/architecture
and all performance targets remains required by `acceptance.md`.

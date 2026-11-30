<p align="center">
  <img src="assets/logo/pg-redis-async-512.png" alt="pg_redis_async logo" width="160" height="160">
</p>

# pg_redis_async

[中文](README.zh-CN.md) | [Design](docs/design/pg_redis_async.md) | [Acceptance requirements](docs/acceptance.md)

> **Early beta — not suitable for production use.** Intended for development,
> testing and evaluation. APIs and behavior may change.

Transactional PostgreSQL outbox for independent Redis targets, delivered by native
PostgreSQL background workers.

A business transaction records *what needs refreshing*. After commit, a sender
reads the current committed state through a registered SQL projection and updates
each explicitly selected Redis target. Business commits never wait for Redis.

- Logged receipted outbox or cardinality-bounded dirty set, with transaction/savepoint rollback.
- Exact `(target, seq)` receipts, including waits from another pooled connection.
- Independent target connection pools with configurable min/max, TLS verification, deadlines and retry backoff.
- At-least-once delivery with Redis session fencing against late requests.
- Bounded storage, per-target dead letters, replay, pause and persistent stop.

Consumers own their tables, triggers, routing, cache keys and deployment policy.
The extension does not broadcast to every configured target or run an application worker.

## When to use this?

Use `pg_redis_async` when PostgreSQL is the source of truth and you want to
**reduce the application code needed to maintain dirty Redis caches**. A source
change can make cached objects stale; each relevant change needs a durable
refresh or deletion obligation, including when Redis is unavailable or an
application process exits after committing the database transaction.

Maintaining that lifecycle separately in API handlers, jobs and scripts means
maintaining commit hooks, retry workers, recovery jobs, connection pools and
per-target completion tracking. Here, consumers record dirty logical keys in the
business transaction. Native PostgreSQL workers then read the latest committed
state through SQL projections, update the selected Redis targets and, when requested, retain exact
receipts. Retry, dead letters, replay and pause controls share one delivery model.

This fits applications that:

- Rebuild Redis values from PostgreSQL and can express refresh/delete operations
  as idempotent current-state projections.
- Want a common dirty-key contract across write paths, using database triggers
  or explicit enqueue calls, with delivery managed inside PostgreSQL.
- Accept asynchronous cache convergence and need to inspect or wait for specific
  committed updates without making every business commit wait for Redis.
- Deliver to independent Redis targets and need isolated retries and completion
  tracking when one target is unavailable.

### How existing PostgreSQL/Redis extensions fit

SQL access and message transport cover parts of this problem. For dirty-cache
maintenance, applications often still need to assemble the commit-aware refresh
and recovery lifecycle. The following comparison concerns the linked projects'
documented integration models:

| Approach | Documented focus | Work remaining for this dirty-cache use case |
| --- | --- | --- |
| [redis_fdw](https://github.com/pg-redis-fdw/redis_fdw#limitations) | SQL queries and writes over Redis foreign tables; Redis writes are not rolled back by PostgreSQL | Add a durable post-commit refresh obligation, background retries and cache-application acknowledgements |
| [pg_redis_pubsub](https://github.com/brettlaforge/pg_redis_pubsub#usage) | Publish channel messages from SQL or triggers | Subscribers still perform the cache update and provide recovery/completion tracking; publishing alone does not confirm the cache was refreshed |
| [ulak](https://github.com/zeybek/ulak#why-ulak) with its [Redis adapter](https://github.com/zeybek/ulak/wiki/Protocol-Redis) | Transactional outbox, native workers, retries and dead letters; Redis delivery uses Streams `XADD` | Add a cache consumer to turn stream messages into latest-state projections and Redis replacements/deletions |
| `pg_redis_async` | Transactional dirty keys, latest-state SQL projections and direct Redis refresh/delete delivery | Define business key mapping, dependency expansion, projections/TTL and read-side cache policy |

The goal is to bring the dirty-cache delivery lifecycle into one PostgreSQL
extension, reducing repeated maintenance code around those lower-level building
blocks. Consumers still decide which related objects become dirty, how reads fill
or bypass caches, and how external writers coordinate. Delivery is eventual and
at least once: choose this model for reconstructible current-state caches.
Applications that need every historical event or synchronous cross-system
atomicity need a different integration contract.

## Installation

| Component | Requirement |
| --- | --- |
| PostgreSQL | **15.10+, 16.6+, 17.2+, 18.7+, or 19.x**; match build and runtime major |
| Rust / pgrx | **1.99.1 / 0.20.1** for source builds |
| Redis | Versions/protocols supported by redis-rs; an explicit standalone writable endpoint |
| Other PostgreSQL extensions | None |

There is no Redis server version gate. Compatibility follows
[redis-rs](https://docs.rs/redis/1.8.0/redis/); check commands, modules and ACLs on
your actual server. `JSON.SET` / `JSON.DEL` require the corresponding module or
server capability. Redis 8.12.0 is a test fixture, not a minimum. Cluster/Sentinel
topology discovery is not implemented.

### Packages and server setup

[GitHub Releases](https://github.com/aiyou178/pg_redis_async/releases) provides
PostgreSQL-major/architecture-specific DEBs and archives for Ubuntu 24.04
(glibc 2.39+), Linux amd64/arm64. Install the matching package, for example:

```sh
sudo dpkg -i postgresql-18-pg-redis-async_<version>_amd64.deb
# Or unpack the matching archive and run its install.sh.
```

Add `pg_redis_async` to the existing `shared_preload_libraries` setting, preserve
other entries, and restart PostgreSQL. Provision a restricted role once per
cluster, then install **in the current business database**:

```sql
-- Cluster administrator; do not grant this role elevated memberships.
CREATE ROLE redis_async_sender NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS;
-- Already connected to the database containing your application tables:
SELECT current_database();
CREATE EXTENSION pg_redis_async;
```

`pg_redis_async.sender_role` can select another provisioned NOLOGIN role before
server startup; installation and workers use that name. The extension creates no
cluster roles. The launcher consumes one worker slot in addition to
`pg_redis_async.max_workers` (default 4). Allow space in `max_worker_processes`.

### Current business database, extension schema and outbox

There is **no separate delivery database**. For a business database named `appdb`:

```text
appdb
├── demo.product                  consumer-owned source table
└── redis_async                   fixed extension schema
    ├── outbox_active             logged receipted pending/retry/dead work
    ├── dirty_set                 logged coalesced dirty logical keys
    ├── receipt_terminal          partitioned applied/retired receipts
    └── target / runtime / ...    extension configuration and delivery state
```

Business DML and enqueue/mark-dirty run in one transaction across schemas in
**that same database**, so both commit or roll back together, including savepoints.
The sender connects to `appdb` and reads these tables and consumer projections.
Consumers use the SQL API; direct outbox writes bypass authorization/accounting.
Different PostgreSQL databases have independent queues, receipts and workers.

`pg_redis_async.databases` explicitly lists the business databases eligible for
delivery. The launcher scans the shared `pg_database` catalog **without connecting
to any database**; it holds no session on a template or maintenance database.
Missing, template, disconnected, malformed or excess entries are skipped
individually. Standby recovery starts no senders. Qualification failures back off
1–60 seconds; only configuration reload or explicit worker start resets that
backoff, not ordinary business commits or ACKs.

## Configure a target

New databases start paused and targets disabled. Names bind endpoint identities;
replacement endpoints require new names. Redis DB 0 is supported; a separate
Redis logical database is not required, but prefixes/fences must be isolated.

```sql
SELECT redis_async.add_destination('cache', '{"host":"redis.example.internal",
  "security":{"auth":"none"},"min_pool_size":1,"max_pool_size":4,
  "options":{"max_inflight_batches":4}}');
SELECT redis_async.add_destination('private_cache', jsonb_build_object(
  'host','redis-b.example.internal','db',2,'security',$1::jsonb));
SELECT redis_async.set_destination_security('private_cache', $1::jsonb);
```

Each destination owns its pool and authentication in the current PostgreSQL database. Bind the complete security object to `$1` in the last two examples. Set `security.auth` to `acl` with both `username` and `password`, `password` with only `password`, or `none` to skip Redis AUTH. TLS defaults to `verify_full`. Supply `ca_certificate` for a private CA and both `client_certificate` and `client_key` for mTLS. A certificate-only destination uses `auth: "none"`. Plain TCP requires `tls_mode: "disabled"`.

A logical restore starts paused. An explicit `none` destination using public roots or plain TCP can be enabled as soon as its new fence is ready. A `none` destination using private TLS material retains that mode and needs its PEM material again. Password and ACL destinations need their credentials again. During a direct upgrade, empty legacy references identify a ready no-AUTH destination. A CA-only reference retains no-AUTH pending TLS provisioning. Any credential reference requires an explicit security object. The `limits` field of `stats(target)` reports `auth_mode`, `requires_tls_material` and `security_configured`.

Send secrets as bound parameters and disable parameter-value logging on that connection, including `log_parameter_max_length` and `log_parameter_max_length_on_error` (both `0`), and in proxies and audit tools. The private table is excluded from logical dumps. Privileged database readers can access it. Protect the data volume, WAL, replicas and physical backups with encryption and access controls.

`min_pool_size` is minimum idle, best effort; `max_pool_size` includes borrowed
connections. Defaults 1/1, bounds `0 <= min <= max <= 32`, max at least 1. Idle
surplus expires after 60 seconds, checked every 5 seconds. Pools are independent
per database/target. DNS is single-flight per slot across target replacement,
invalidates on connection failure, and never reuses another endpoint's addresses.
Spare connections validate the existing session fence and
never install an older epoch. Checkout does not add a fence RTT; every actual
write checks the fence atomically. Capabilities are cached per connection.
Background connection failures wake waiting borrowers with the underlying error
(including authentication/fencing), rather than silently becoming checkout timeouts.

Default concurrency is one in-flight batch per target. `max_inflight_batches`
may rise to max pool size; the sender excludes overlapping logical identities
and compiled physical keys across batches. Each batch uses one connection and
pipelines independent identity-level Lua calls, inspecting every reply. TLS,
DNS, I/O and pool maintenance run continuously on a separate native I/O thread;
PostgreSQL SPI stays on the sender's main thread.

### Fencing and managed Redis

The default `strict_persistent` fence requires a preseeded, nonexpiring key:

```sql
SELECT fence_key FROM redis_async.stats('cache');
```

Use an administrative Redis connection to `SET <fence_key> 00000000000000000000
NX` before first enabling delivery. Preserve that key through cache maintenance,
restart and restore; never reset it while an old writer can still execute.
The sender installs a monotonically increasing PG epoch, and checks it in every
Lua unit. A timed-out connection/pipeline invalidates the whole pool; retry uses a
new committed epoch before further writes. Isolate the old PostgreSQL primary
before promotion. Neither closing TCP nor an applied receipt fences an old host.

`set_target_options` supports these explicit choices:

| Option | Meaning |
| --- | --- |
| `eviction_check: "strict"` | Default: `CONFIG GET maxmemory-policy` must succeed; strict persistent fencing accepts `noeviction` or `volatile-*` |
| `eviction_check: "best_effort"` | CONFIG ACL/unsupported-command denial becomes a warning metric; a known unsafe policy still fails in strict fence mode |
| `eviction_check: "disabled"` | Skip CONFIG; the operator takes responsibility for fence preservation |
| `fence_mode: "auto_bootstrap_cache"` | Opt in to initializing a missing key with a persistent timestamp/UUID/epoch token, including on ephemeral/allkeys caches |

Cache mode has **weaker stale-write guarantees across complete keyspace loss**.
It cannot prove all old cache contents are reconstructed. A new missing-fence
bootstrap on a previously used target sets durable `resync_required`; ordinary
reconnects do not. A `<fence>:cold` witness lets a retry recover this fact after a
lost bootstrap reply. Acknowledgement remembers the witness, so re-enabling does
not reopen the same alert. Pool cold counts and the durable cold-event total are
separate metrics. Rebuild/check the target's complete projection
space, pause and confirm quiescence, then call `acknowledge_resync(target)`.
Never treat that acknowledgment as performing the rebuild itself. Pause and
isolate writers before changing fence modes or reseeding an incompatible token.
A confirmed paused strict-to-cache transition accepts the legacy decimal token;
returning to strict requires an explicitly reseeded persistent token.

Required Redis ACLs depend on selected options/plans: AUTH/SELECT as applicable,
EVAL/EVALSHA/SCRIPT LOAD, fence GET/SET/PTTL (including the cold witness in cache mode), configured capability checks and all
expanded plan commands. Validate them against the server. The extension never
silently redirects or changes Redis DB.

## Register consumer projections

Consumers own business schemas, tables, triggers, dependency expansion, key
prefixes and TTL. A projector must be a **STABLE SECURITY INVOKER** function
`(text,jsonb) -> jsonb` with a pinned `search_path` excluding `$user`/`pg_temp`.
The restricted sender needs explicit schema/table/function privileges and RLS
policies; projections execute in a fresh **READ ONLY READ COMMITTED** transaction.

```sql
CREATE SCHEMA demo;
CREATE TABLE demo.product(id bigint PRIMARY KEY, name text NOT NULL);
GRANT USAGE ON SCHEMA demo TO redis_async_sender;
GRANT SELECT ON demo.product TO redis_async_sender;
CREATE FUNCTION demo.product_v1(k text,ctx jsonb) RETURNS jsonb
LANGUAGE sql STABLE SET search_path=pg_catalog AS $$
 SELECT CASE WHEN p.id IS NULL THEN
   jsonb_build_object('operations',jsonb_build_array(
     jsonb_build_object('kind','delete','keys',ARRAY['demo:product:'||k])))
 ELSE jsonb_build_object('operations',jsonb_build_array(
   jsonb_build_object('kind','set','key','demo:product:'||k,'value',p.name,
     'expiry',jsonb_build_object('kind','none')))) END
 FROM (SELECT 1) seed LEFT JOIN demo.product p ON p.id=k::bigint
$$;
SELECT redis_async.register_projector('product','v1','demo.product_v1(text,jsonb)');
SELECT redis_async.configure_projector_policy('product',
  ARRAY[session_user]::regrole[], ARRAY['cache'], ARRAY['demo:product:']);
SELECT redis_async.activate_projector('product','v1');
SELECT redis_async.set_enabled('cache',true);
SELECT redis_async.request_worker_start();
-- Outside a transaction; use the current business DB name and preserve siblings.
ALTER SYSTEM SET pg_redis_async.databases='appdb';
SELECT pg_reload_conf();
```

Policies store role names and resolve live roles at admission. `authorization_mode`
defaults to `session`; `set_security_policy('effective','unknown')` instead uses
the outer SET ROLE identity. Definer wrappers do not implicitly authorize their
owner. Grant application roles only schema USAGE and needed API EXECUTE rights.
Use `grant_receipt_reader(role_name)` for explicit cross-role receipt reads;
unavailable/unauthorized tickets return the same `unknown` result by default.
An explicit `receipt_privacy => 'error'` policy exposes an authorization error.

Registered versions should be treated as immutable. Definition digest enforcement
is opt in: `set_projector_guard(name,version,'canonical')` hashes body/language,
arguments/result and function settings, avoiding deparser-format hashes. Default
`none` still checks the function contract and privileges. Test canonical guards
across your actual dump/restore and PostgreSQL major upgrade path.

## Choose an enqueue mode

For trigger-driven dirty-cache convergence, use **coalesced dirty keys**:

```sql
BEGIN;
UPDATE demo.product SET name='tea' WHERE id=42;
SELECT redis_async.mark_dirty('cache','product','42');
-- Or mark_dirty_batch('cache','product',ARRAY['42','43']).
COMMIT;
```

Repeated writes update one `(target,projector,logical_key)` row and increment its
`dirty_gen`. Completion deletes only the captured generation, so a concurrent
committed update stays dirty. There are no per-write receipts or terminal rows;
capacity is bounded by distinct outstanding keys, not update frequency.

Use **receipted enqueue** when a caller needs a precise barrier:

```sql
BEGIN;
INSERT INTO demo.product VALUES(42,'tea');
SELECT redis_async.enqueue('cache','product','42');
SELECT redis_async.transaction_receipts(ARRAY['cache']) AS tickets
\gset
COMMIT;
SELECT (redis_async.wait_synced(:'tickets'::redis_async.receipt[],2000)).*;
```

Collect in the DML transaction after the final relevant writes. Savepoint rollback
removes its work and collected tickets. Wait after commit, possibly on another
pooled connection to the **same business database**, with the same authorized
identity or an explicit receipt-reader grant. Multiple targets require their own
receipts. Sequence allocation is not commit order: `max(seq)` is not a barrier.

`applied` means PG committed confirmation of a successful fenced Redis unit, or
an explicitly returned local `noop` plan. `timeout` leaves work pending and the
business commit intact. `terminal` includes dead/retired/unknown; inspect each
item. An expired or unauthorized proof is `unknown`, never inferred applied.
Waits use shared change generations and backend latches with a bounded fallback;
READ COMMITTED is required, with a maximum timeout of 30 seconds and 64 waiters per database. Each waiter subscribes to every exact ticket in its request. A committed receipt transition wakes matching waiters. A whole-partition expiry can wake all waiters for the affected target.
A transaction may collect at most 65,536 internal changes/receipts and cannot be
prepared with surviving extension changes.

Delivery is at least once. Lost replies or failed PG ACK transactions re-project
latest committed state and retry after bounded backoff. Redis success does not
prove AOF/replica durability or current cache contents. Newer projector revisions
can proceed past older dead rows. `replay_dead_letter` only replays the currently
activated revision; obsolete dead tickets remain for explicit retirement.

## Plan format and limits

Plans contain `operations`, or exactly `{"operations":[],"noop":true}`. Keys must
match captured policy prefixes and cannot touch `__pg_redis_async:`. A noop may
complete locally; `noop_verify_fence: true` requires a Redis check instead.

| Kind | Fields |
| --- | --- |
| `set` | `key`, string `value`, explicit `expiry` |
| `json_set` | `key`, JSON `value`, `expiry`, optional `path` (default `$`) |
| `json_del` | `key`, optional `path` (default `$`) |
| `delete` / `unlink` | Nonempty `keys` |
| `hset` / `hdel` | `key`, `fields` object / nonempty field array |
| `sadd` / `srem` / `zrem` | `key`, nonempty `members` array |
| `zadd` | `key`, `members` object mapping member to finite score |
| `script` | Registered `name`, `version`, `keys`, `args` |

Expiry is `{"kind":"none"}`, `{"kind":"relative","ms":...}`,
`{"kind":"absolute","unix_ms":...}`, `{"kind":"keep"}` or
`{"kind":"persist"}`. Relative SET uses `PX`; absolute SET uses `SET` +
`PEXPIREAT` inside the same Lua group, avoiding an implicit Redis 6.2 `PXAT`
requirement. `keep` preserves TTL (`SET KEEPTTL` requires server support).
A JSON sub-path update with `none` preserves the enclosing key TTL; use `persist`
to remove it explicitly. Root JSON `none` removes TTL. Relative TTL starts again
on retry. Optional `min_version: {"key":"demo:version:42","value":"123"}`
compares normalized decimal strings on both sides, including existing leading
zeros; consumers own version keys and their source-version meaning.

Registered scripts are restricted data templates, not arbitrary Lua. They allow
SET, DEL, UNLINK, PERSIST, PEXPIREAT, PEXPIRE, HSET and HDEL with KEYS/ARGV indices
1–99, up to 64 lines. Register with `register_script(name,version,source,prefixes)`
and permit `name@version` in the projector. Plans expand into flat RESP arguments
with deduplicated KEYS. A pipeline reduces RTTs; each identity's Lua call is a
separate atomic group. **Atomic does not mean rollback on runtime error**;
partial writes must be repairable by idempotent retry. No arbitrary command names
or consumer-supplied Lua run on Redis.

Defaults: 32 identities/128 rows from a 512-row scan per target batch; 1 MiB total
wire budget; 128 plan operations/512 expanded commands/512 arguments per command;
256 KiB projection;
1,024-byte logical key; up to 1,024 input keys/wait receipts. Target options expose
`batch_rows`, `batch_keys`, `connect_timeout_ms` (2,000), `command_timeout_ms`
(2,000), `projection_timeout_ms` (100), `max_event_attempts` (10). The sender
checks the batch budget before starting each identity. The budget is 500 ms with
one eligible target and 16 ms when at least two targets are enabled and outside
network backoff. A running projection has its own timeout. Deferred identities
keep their attempt counts. Between target turns the sender processes ready Redis
replies. If a competing target exceeds its budget, its next projection waits for
the time the batch took, up to 250 ms.
Deterministic event errors retry to dead; infrastructure/ACL/unknown proxy errors
back off the target without poisoning healthy work.

## Capacity, retention and operations

Admission uses shared atomic reservations. New scopes initialize during target
configuration; top-level/savepoint rollback reclaims provisional scopes.
Restart reconstruction uses a short barrier released before
business DML continues, holding no queue write lock to commit. Initialize in
READ COMMITTED before a fixed-snapshot transaction's first use. Rollback/savepoint
abort undoes reservations; a failed target reservation immediately undoes its DB
reservation. Deletion/ACK credits become reusable by other transactions only on
commit. CAS revalidation uses this reservation's own post-CAS values, so another
transaction's private credits cannot invalidate an admitted reservation.
Administrators serialize before reading and merging partial limit updates;
decreases and CAS admission recheck one another. Defaults are 65,536 active rows/target, 262,144/DB,
1,536 estimated bytes/row and four times the active-row cap for terminal capacity.
Receipted capacity must cover rate × retention; dirty mode has no per-write
terminal growth. `terminal_bytes` must be at least 256, the estimate for one
terminal row. Dropped databases/extensions release obsolete shared scopes.

```sql
SELECT redis_async.configure_limits(
  '{"active_rows":100000,"active_bytes":153600000,"terminal_rows":2000000,"terminal_bytes":512000000}',
  'cache');
SELECT redis_async.set_retention('2 hours','7 days');
SELECT redis_async.set_overflow_policy('cache','evict_oldest_applied','1 minute');
```

Omit target (or pass NULL) for database capacity/overflow. A target without a
`quota_policy` row inherits the database overflow mode and `minimum_retention`.
The default floor is one minute unless configured at database or target scope.
An explicit target row
wins for target-only failures, including `backpressure`; `configure_limits`
creates a row that copies the then-effective overflow mode and floor, which later
database changes do not replace. Upgrades preserve explicit target policies;
review and adjust them when changing database defaults.

`backpressure` raises `53000`. `evict_oldest_applied` may discard successful proofs
past the minimum floor only to relieve terminal capacity pressure, with both
active rows and bytes available and **every failing scope** authorizing eviction.
A failing backpressure or fail-open scope prevents eviction, even if the other
failing scope allows it. Admission first trims its own target; only once target
capacity is satisfied may continuing database terminal pressure under database
eviction reclaim other targets' eligible proofs. Both steps share a bounded
64–1,000-row budget and respect the database and each target's retention floor.
If admission still fails, a subtransaction rolls back all speculative proof
deletions, ledger debits and cleanup counters before deciding the outcome.
Background cleanup also trims at the 90% terminal watermark; the database sweep
includes eligible history from retired targets.

Only still-failing scopes decide the outcome: omission requires **every failing
scope** to allow `fail_open_resync`; a failing backpressure or exhausted eviction
scope rejects the statement even if the other scope allows omission.
`fail_open_resync` persists
a bounded per-target resync request (exposed as `resync_required`) and omits new work instead of aborting the business transaction.
Under fail-open, receipted batch enqueue returns an **empty array**, scalar enqueue
returns NULL, and dirty mode may omit newly distinct keys. Existing obligations
remain. Consumers must monitor/rebuild; do not interpret omitted work as applied.

Applied and retired retention default to 24 hours / 7 days; durations must be
positive, finite and contain no calendar years/months. Shortening affects existing
terminal rows; increasing cannot restore deleted proofs. Terminal receipts use
UTC-day partitions. Cleanup starts at 1,000 rows and may grow to 10,000 per
batch within a soft 50 ms budget. Each state gets half the batch, ordered by
expiry. After deleting at least half the initial batch size, the sender schedules
its next cleanup after 25 ms. The usual interval is one second. Today/tomorrow
partitions are prepared with standalone creation
and ATTACH. Whole expired partitions use per-day counts and a separate NOWAIT
maintenance transaction; active receipt readers/writers defer that DDL while
bounded row cleanup continues. ACK captures one timestamp for partition routing
and insertion. Terminal ledgers aggregate statement transition tables.
ACKs and evictions update separate insertion/deletion streams; deletion entries
reuse fixed PostgreSQL process slots, and the net-count view serves reconstruction
and partition removal. An open eviction transaction does not lock the ledger row
used by same-target ACKs. Both streams are discarded with their expired partition
and excluded from logical configuration dumps.
Pending/retry/dead work never ages out. `pg_redis_async.clean_batch_size` and
`clean_budget_ms` are reloadable. Logical budgets do not bound WAL, indexes,
bloat, temporary files or filesystem use.

- Pause: `set_enabled(target,false)` or `set_database_delivery(false)`; commit,
  then `wait_quiescent(token)`. An unreachable old writer can prevent sealing.
  Already safe paused targets stay sealed across pool/security changes. Offline
  stop can seal without a worker when no outstanding granted writer remains.
- Stop/start: `request_worker_stop()` / `wait_worker_stopped(token)`, then remove
  the database from the allowlist if needed. `request_worker_start()` explicitly
  reactivates stopped delivery. Oversubscribed scheduling drains outstanding
  batches and rotates for dirty/probe work, rather than killing workers every 5s.
- Repair/replay: inspect `stats()`, `dead_letter` and admin-only
  `dead_letter_detail` / `dirty_dead_letter`. Repair, then
  `replay_dead_letter(target,max_rows)`. Retire exact tickets with
  `retire_receipts(tickets,reason)` or dirty work with `retire_dirty(target,reason)`
  after a confirmed pause. Run `retire_target` and extension removal in READ COMMITTED so their admission locks cover the latest committed receipts and dirty keys.
- Observe: `stats(target).limits` includes pool configuration, current sampled
  pool usage, projection/Redis timings, cumulative apply/coalesce/batch/reconnect/
  cleanup/config-error counts and disjoint enqueue-to-ACK latency buckets.
  `database_stats()` includes worker timing/SPI aborts, capacity and retention.
  Cleanup/SPI-abort counters cover the current postmaster lifetime; other stored totals survive restart.
  `quota.ready` distinguishes reconstructed counters; usage includes reservations
  held by open transactions. Pool metrics are sampled about once per second.
  `pg_monitor` sees aggregates, without the cluster allowlist, credentials or raw
  logical keys. Pool cold/eviction metrics are scoped to the current pool; observed bootstrap
  witnesses also maintain a durable cold-event total. Ordinary reconnects do not
  set `resync_required`; a new missing-fence bootstrap on a previously used target
  or fail-open overflow does. Acknowledgement retains the last witness, including
  evidence recovered after a lost bootstrap reply.
- Restore/upgrade: logical dumps carry configuration only, not active queues,
  dirty keys, receipts, runtime, identity or delivery intent. Restore is inert;
  backfill and enable explicitly. Install the matching binary for each PG major.
  SQL compatibility uses an explicit ABI. Registered projectors must have a
  pinned `search_path`; the upgrade preflight rejects unpinned definitions with
  an `ALTER FUNCTION ... SET search_path` hint. Additive UPDATE accepts queued/dead
  work after pause, sealing, sender stop/removal and exclusive ownership; replace
  a loaded library with PostgreSQL stopped. DROP still requires empty work and a
  sealed/stopped sender. Never promote a standby before isolating the old primary.

## Development

```sh
cargo install cargo-pgrx --version 0.20.1 --locked
cargo pgrx init --pg18 "$(command -v pg_config)"
cargo pgrx package --no-default-features --features pg18 --pg-config "$(command -v pg_config)" --out-dir target/package --cargo=--locked
cargo test --no-default-features --features pg18 --test native
uv run --script tests/integration.py --package target/package --sql-only
uv run --script tests/integration.py --package target/package --redis-image redis:8.12.0-alpine
# Optional workload measurement, on the same disposable topology:
uv run --script tests/integration.py --package target/package --benchmark-case B01 --benchmark-seconds 60 --benchmark-output /tmp/pgra-b01.json
```

Select exactly one feature pg15–pg19. The harness copies PostgreSQL into a private
installation, runs pgTAP with `prove`/`psql`, then uses two independent disposable
Redis containers and fault proxies. It accepts no external connection string.
Docker, OpenSSL, Perl, pgTAP and uv are test dependencies; pgTAP is not a runtime
dependency. Linux DNS-failover cases use `libnss-wrapper` only inside the private
server environment. `--redis-image-b` selects a different B server version;
`--upgrade-from` adds an offline prior-payload upgrade scenario.
The [acceptance requirements](docs/acceptance.md) and [review specification](docs/design-review-spec.md) define the cases and performance budgets. CI retains the results for each revision.

[Actions](.github/workflows/ci.yml) defines all ten PG/architecture build and test
combinations. `scripts/package.sh` produces DEB/archive/manifest/checksums; tag
releases use the same package layout. A tag must match Cargo's version. Do not
reuse a library across PG majors or CPU architectures. On Homebrew LLVM, pgrx may
need `CLANG_NO_DEFAULT_CONFIG=1`, `SDKROOT` and `LIBCLANG_PATH`.

## License

[MIT](LICENSE).

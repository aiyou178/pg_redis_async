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

- Logged outbox with transaction and savepoint rollback.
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
state through SQL projections, update the selected Redis targets and retain exact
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
| PostgreSQL | **15.10+, 16.6+, 17.2+, 18.7+, or 19.x**; build and runtime major must match |
| Rust / pgrx | **1.99.1 / 0.20.1** for source builds |
| Redis | Server versions supported by redis-rs; standalone writable endpoint |
| Other PG extensions | None |

There is no hardcoded Redis server version gate. Server-version compatibility follows
[redis-rs](https://docs.rs/redis/1.8.0/redis/); validate every command, module and ACL
needed by the extension and your projections against the actual target server.
`JSON.SET` is needed only by plans using it. Redis **8.12.0** is the example fixture version,
not a minimum version. Cluster/Sentinel topology discovery is not implemented. PostgreSQL minor
minimums apply to the running server as well as the headers used by pgrx.

### Server packages

The [release workflow](.github/workflows/release-packages.yml) prepares separate
DEBs and binary archives for **PostgreSQL 15–19 × Linux amd64/arm64**, built on
Ubuntu 24.04 (glibc 2.39+). Download the matching PostgreSQL major and architecture from
[GitHub Releases](https://github.com/aiyou178/pg_redis_async/releases).
For example, after downloading a PG18/amd64 package:

```sh
PGRA_PACKAGE_VERSION='<downloaded-package-version>'
sha256sum -c "pg_redis_async-${PGRA_PACKAGE_VERSION}-pg18-linux-amd64.SHA256SUMS"
sudo apt install "./postgresql-18-pg-redis-async_${PGRA_PACKAGE_VERSION}_amd64.deb"
```

For the binary archive, unpack it and run `sudo ./install.sh /path/to/pg_config`
from its directory. The installer requires Python 3, checks the archive's PostgreSQL
major and CPU against the host, validates the minor baseline, and copies the library
and SQL files into that installation. Each asset includes build information and
checksums. See [development](#development) to build for another compatible host.

### Enable in PostgreSQL

Add the extension to `shared_preload_libraries`, preserving existing entries,
and restart PostgreSQL. Install the sender role once per cluster, then the SQL
extension directly in your existing business database. No separate delivery
database is needed: the logged outbox and source tables must share a database for
atomic enqueue with business DML. Connect to that database first:

```sql
CREATE ROLE redis_async_sender NOLOGIN;
SELECT current_database(); -- your existing business database
CREATE EXTENSION pg_redis_async;
SELECT extversion FROM pg_extension WHERE extname = 'pg_redis_async';
```

The extension is named `pg_redis_async`; its dedicated schema in the current
business database is named `redis_async`. For an existing database `appdb`, the
objects relate as follows:

| Layer / object | Example | Purpose |
| --- | --- | --- |
| Current business database | `appdb` | Holds both the consumer's source tables and this database's extension state |
| Consumer table | `demo.product` | Remains in the consumer's own schema |
| Extension schema | `redis_async` | Namespace for extension-managed tables and SQL functions inside `appdb` |
| Logged outbox table | `redis_async.outbox_active` | Stores pending, retry and dead delivery work |
| Terminal receipt table | `redis_async.receipt_terminal` | Stores applied/retired receipts until retention cleanup |

Business DML and `redis_async.enqueue()` run in the same transaction: the source
change and outbox insertion commit or roll back together, even though their
tables are in different schemas. After commit, the sender connects to this same
database to read the outbox; successful delivery acknowledgements are committed
in later worker transactions. Applications use the extension functions rather
than directly reading or modifying its internal tables. Each database where the
extension is installed has its own `redis_async` schema and outbox; a wait on
another pooled connection must still use the original database.

The launcher uses the existing maintenance database `postgres` only for discovery;
it does not store delivery work there. Only non-template
databases explicitly listed in `pg_redis_async.databases` are eligible. A new
extension starts paused, and a new target starts disabled.

| Setting | Default / meaning |
| --- | --- |
| `pg_redis_async.databases` | Empty; comma-separated database allowlist, up to 64 names |
| `pg_redis_async.max_workers` | 4 database senders; reserve another PG worker slot for the launcher |
| `pg_redis_async.credentials_file` | Absolute path to the protected JSON credential/CA file |

These settings accept reloads; loading the library initially requires a restart.
The sender role needs database `CONNECT`, consumer schema `USAGE`, projection
`EXECUTE`, and only the source `SELECT` privileges it needs. Keep it `NOLOGIN`,
without superuser, RLS bypass or inherited privileged roles.

## Usage

### Configure an explicit target

As the extension administrator, create a target with a stable name and endpoint.
Each database supports up to 16 non-retired targets:

```sql
SELECT redis_async.configure_target(
  name => 'cache', redis_host => 'redis.example.invalid',
  tls_mode => 'verify_full', ca_ref => 'internal_ca',
  credentials_ref => 'cache_writer');
SELECT redis_async.set_target_pool('cache', min_pool_size => 1, max_pool_size => 4);
SELECT fence_key FROM redis_async.stats('cache');
```

The credential file is owned by the PostgreSQL OS user, a regular file with mode
`0600`; the sender does not follow a final-component symlink. References resolve
only here, never inside queued payloads:

```json
{
  "credentials": {"cache_writer": {"username": "writer", "password": "replace-me"}},
  "cas": {"internal_ca": "-----BEGIN CERTIFICATE-----\n...\n-----END CERTIFICATE-----"}
}
```

Omit `ca_ref` to use public roots. `credentials_ref => NULL` explicitly means no
AUTH; plain TCP requires explicit `tls_mode => 'disabled'`. Failed authentication
or TLS never falls back to another target, anonymous access or unverified TLS.

**Provision the returned fence key exactly once on a fresh, isolated keyspace.**
In the configured Redis DB, set it to `00000000000000000000` with `NX`, without a
TTL. Use `noeviction` or `volatile-*`. Protect `__pg_redis_async:*` from other
writers and limit the sender's Redis ACL to its fence and consumer key prefixes.
After key loss or restoring an older Redis snapshot, isolate old sessions and
rebuild using a new target identity; never blindly reset an old fence to zero.
Grant only the commands needed by the connection, fence and registered plans:
`AUTH` when configured, `SELECT`, `CONFIG GET` to inspect the eviction policy,
`COMMAND INFO` for declared capabilities, `SCRIPT LOAD`, `EVAL` / `EVALSHA`, and
commands invoked inside the scripts, including fence `GET` / `PTTL`. Limit key
access to the returned fence and the declared consumer prefixes. Do not grant
application writers access to the fence. Plans using modules need the module's
commands and permissions on that actual server.

`set_target_pool(target, min_pool_size, max_pool_size)` configures a real pool
per target and per database sender. Defaults are **1/1**; valid bounds are
`0 <= min <= max <= 32`, with `max >= 1`. Min is the idle connection count the
pool tries to maintain; max includes checked-out connections. An active target
first performs one fenced handshake even with min zero. Extra idle connections
expire after 60 seconds (checked every 5 seconds); checkout plus execution has a
2-second deadline. An unreachable endpoint cannot guarantee the configured minimum.
Pool limits do not add concurrent batches: each target still has at most one
in-flight batch. Increasing max therefore does not promise higher throughput.

Changed bounds take effect after commit, close the old pool and establish a new
fencing epoch. Unconfirmed work is retried. Identical bounds are a no-op.
Credential/security rotation or an uncertain request discards the entire affected
pool; additional sockets share its epoch and only validate the existing fence.
`stats(target).limits->'pool'` exposes configured bounds. Connections are never
shared across targets or Redis DBs. Redis DB 0 can be used directly; another
logical DB is optional, with key-prefix and fence isolation still required.

### Register a current-state projection

This example uses the administrator's login as the enqueue identity. Applications
should receive a dedicated policy and the narrow SQL grants they need.

```sql
CREATE SCHEMA demo;
CREATE TABLE demo.product (id bigint PRIMARY KEY, name text NOT NULL);
GRANT USAGE ON SCHEMA demo TO redis_async_sender;
GRANT SELECT ON demo.product TO redis_async_sender;

CREATE FUNCTION demo.product_v1(logical_key text, context jsonb)
RETURNS jsonb LANGUAGE sql STABLE
SET search_path = pg_catalog
AS $$
  SELECT jsonb_build_object('operations', jsonb_build_array(COALESCE(
    (SELECT jsonb_build_object(
       'kind', 'set', 'key', 'demo:product:' || p.id,
       'value', jsonb_build_object('name', p.name)::text,
       'expiry', jsonb_build_object('kind', 'none'))
     FROM demo.product p WHERE p.id = logical_key::bigint),
    jsonb_build_object('kind', 'delete',
      'keys', jsonb_build_array('demo:product:' || logical_key))
  )));
$$;

SELECT redis_async.register_projector('product', 'v1',
  'demo.product_v1(text,jsonb)'::regprocedure);
SELECT redis_async.configure_projector_policy('product',
  ARRAY[session_user]::regrole[], ARRAY['cache'], ARRAY['demo:product:']);
SELECT redis_async.activate_projector('product', 'v1');
```

The sender invokes projections with its own restricted privileges and a fresh
committed snapshot on each attempt. Registered definitions and versions are
immutable. Plans support bounded `set`, `json_set`, `delete` and registered
retry-safe script templates; see [plan format](#plan-format-and-limits) below.
Application logins need `USAGE ON SCHEMA redis_async` and only the `EXECUTE`
grants they use: `enqueue`, `enqueue_batch`, `transaction_receipts`,
`receipt_status` and `wait_synced`. Policies must explicitly allow their roles,
targets and prefixes. Configuration and administration remain restricted to the
extension owner. An operator may provision the `redis_async_reader` role for
cross-login receipt reads; ordinary applications read only their own receipts.

After provisioning the fence, enable delivery and register the database:

```sql
SELECT redis_async.set_enabled('cache', true);
SELECT redis_async.request_worker_start();
-- Use the current business database name and preserve any existing allowlist entries.
-- ALTER SYSTEM runs outside a transaction; appdb is an example.
ALTER SYSTEM SET pg_redis_async.databases = 'appdb';
SELECT pg_reload_conf();
```

### Enqueue and wait after commit

In `psql`, save the actual receipt array after the final related DML:

```sql
BEGIN;
INSERT INTO demo.product VALUES (42, 'tea');
SELECT redis_async.enqueue('cache', 'product', '42');
SELECT redis_async.transaction_receipts(ARRAY['cache']) AS tickets
\gset
COMMIT;

SELECT (redis_async.wait_synced(:'tickets'::redis_async.receipt[], 2000)).*;
```

The wait may run on another connection to the **same database with the same
`session_user`**, or an explicitly authorized receipt reader. Pass all target
receipts to wait for multiple targets. `seq` allocation is not commit order;
maximum sequence numbers and ranges are not barriers.

| Result | Meaning |
| --- | --- |
| `applied` | All requested tickets received successful Redis replies and PG committed their acknowledgments |
| `timeout` | Some tickets are pending; the business commit remains committed |
| `terminal` | At least one ticket is dead, retired or unknown; inspect the returned items |

`applied` is historical evidence, not a guarantee that Redis still holds the value
or has persisted it to AOF/replicas. Repeated attempts must be idempotent. A Lua
operation group prevents interleaving, but runtime errors can leave partial
writes. Reply loss causes re-projection and retry, not an assumed success.

### Plan format and limits

A projection returns an `operations` array. Keys must match the captured policy
prefixes, and the registered projector version must declare any required commands
or script versions. The only empty plan is `{"operations":[],"noop":true}`.

| Operation | Required fields |
| --- | --- |
| `set` | `key`, string `value`, `expiry` |
| `json_set` | `key`, JSON `value`, `expiry`; replaces the JSON root and requires `JSON.SET` |
| `delete` | Nonempty `keys` array |
| `script` | Registered `name`, `version`, `keys`, `args`; projector permits `name@version` |

`expiry` is exactly one of `{"kind":"none"}`,
`{"kind":"absolute","unix_ms":...}` or `{"kind":"relative","ms":...}`.
An absolute expiry in the past deletes the key. Relative expiry is recomputed on
retry and can extend lifetime; use it only when that behavior is intended.

```json
{"operations":[{"kind":"set","key":"demo:42","value":"tea","expiry":{"kind":"none"}},{"kind":"delete","keys":["demo:obsolete"]}]}
```

`register_script` accepts bounded templates, not arbitrary Lua: up to 64 lines of
`redis.call('SET', KEYS[n], ARGV[n])`, `DEL` / `PERSIST` with one `KEYS` argument,
or `PEXPIREAT` with one `KEYS` and one `ARGV` argument; indices are 1–99.
For example:

```sql
SELECT redis_async.register_script('replace', 'v1',
  $script$redis.call('SET', KEYS[1], ARGV[1])$script$, ARRAY['demo:']);
```

Declare `allowed_scripts => ARRAY['replace@v1']` when registering the projector
version, then return a `script` operation referencing `replace` / `v1`.
`required_capabilities` lists commands checked with `COMMAND INFO` before apply.
Each ticket's complete plan executes in one fenced Lua call. A runtime error can
leave earlier writes in place; retries must repair partial execution. SQL
projection, network delivery and PostgreSQL acknowledgement are separate phases.

| Resource | Limit / default |
| --- | --- |
| Due tickets absorbed for one matching identity | 128 per batch; target/projector version/revision/policy/key must match |
| Work per target | One in-flight batch; other identities and targets rotate |
| Per-ticket plan | 128 operations, 512 expanded commands, 256 KiB projection, 1 MiB encoded request |
| Logical key | 1,024 bytes |
| `enqueue_batch` / one receipt wait | Up to 1,024 tickets |
| Projection / connection / checkout-through-apply deadline | 100 ms / 2 s / 2 s |
| Wait timeout | 200 ms default, 30 s maximum; monotonic clock |
| Definite event failures | Dead after 10; network/uncertain execution instead triggers target backoff |

Different versions of one key are not merged. A dead older version blocks its
newer version until replayed or explicitly retired. These limits bound work;
they are not throughput or latency guarantees.

## Operations

- Pause a target with `set_enabled(name, false)`; commit, then call
  `wait_quiescent(token)`. A previous writer must be fenced before success;
  an unreachable target may time out.
- Inspect sanitized `stats()` / `database_stats()`. `pg_monitor` can read these
  aggregates, not logical keys or raw outbox data. `stats()` lists up to 16 active
  targets; passing a name also includes a retired target. `database_stats()`
  exposes database budgets, worker startup/sweep timing and discovery delay.
  Monitor oldest pending work, retry time, failures, dead tickets and capacity.
- After fixing an event error, `replay_dead_letter(target, max_rows)` replays the
  original tickets only for that target (default 100, maximum 1,000). Explicit
  abandonment uses `retire_receipts(receipts, reason)` after a completed pause
  barrier. Reasons match `^[a-z][a-z0-9_]{0,63}$`. Retire an empty paused target
  with `retire_target(target, reason)`; its name cannot be reused.
- Rotate protected files atomically and call `reload_credentials()`. Only
  targets whose referenced materials changed reconnect. Endpoint identity
  changes require a new target name.
- Before drop/offline upgrade, stop new enqueue, settle or retire outstanding
  work, commit `request_worker_stop()`, wait for `wait_worker_stopped(token)`,
  remove the database from the allowlist, then reload.
- **Fence the old PostgreSQL primary before promoting another writer.** Logical
  restore starts paused with a fresh installation identity and no old receipts.

Storage is finite. Per-target and database quotas reserve future receipt space
at enqueue. Exhaustion or concurrent reservation pressure raises `53000` and
fails the business transaction; pending/dead work is never silently discarded.
Configure capacity with
`configure_limits('{"active_rows":...,"active_bytes":...,"terminal_rows":...,"terminal_bytes":...}', target)`;
omit `target` for the database-wide budget. Admission uses 16 escrow buckets,
so contention or fragmentation can conservatively raise `53000`; retry the
whole business transaction. Default active capacity is 65,536 rows per target and
262,144 per database, with an estimated byte budget of 1,536 per active row.
Terminal row capacity is four times active capacity and reserves 256 bytes per
ticket at enqueue. Allow additional disk space for WAL, indexes, vacuum and bloat.

Configure database-wide terminal retention as the extension administrator:

```sql
SELECT redis_async.set_retention(applied => interval '48 hours', retired => interval '14 days');
SELECT redis_async.database_stats()->'retention';
```

Defaults are **24 hours applied / 7 days retired**, measured from `terminal_at`.
Durations must be positive and finite, without calendar months/years; days are
normalized to fixed 24-hour durations. Changes are transactional and persist in
logical configuration dumps. Shortening a window applies to existing terminal
timestamps at the next bounded cleanup, so it can expire previously retained
proofs. Increasing it cannot recover deleted proofs. Cleanup removes at most 100
rows per state per sweep; paused/stopped senders can delay cleanup, so retention
is not an exact deletion deadline. After cleanup a ticket is `unknown`.
Pending, retry and dead tickets never expire through this setting.

### Offline extension updates

Stop new enqueue, settle or explicitly retire pending work, request stop and wait
for the committed stop token, then remove this database from the allowlist and
reload. Stop PostgreSQL, install the matching library/SQL package for its
major and CPU, and restart. In each affected database run
`ALTER EXTENSION pg_redis_async UPDATE;` using the packaged migration, then inspect configuration,
re-add the database to the allowlist and explicitly start delivery. All databases
using this shared library must be upgraded before resuming their senders.
The SQL upgrade preserves target identities, receipts, policies and quotas;
never replace a loaded library in a running PostgreSQL process.

## Development

Use Rust **1.99.1**, `cargo-pgrx` **0.20.1**, matching Clang/libclang majors and
server headers for the chosen PostgreSQL major. Select exactly one Cargo feature:
`pg15`, `pg16`, `pg17`, `pg18` or `pg19`; the default is `pg18`.
For example, with PostgreSQL 18 on `PATH`:

```sh
cargo install cargo-pgrx --version 0.20.1 --locked
cargo pgrx init --pg18 "$(command -v pg_config)"
cargo fmt --all --check
cargo clippy --locked --no-default-features --features pg18 --all-targets -- -D warnings
cargo pgrx package --no-default-features --features pg18 --pg-config "$(command -v pg_config)" --out-dir target/package --cargo=--locked
uv run --script tests/integration.py --package target/package --sql-only
uv run --script tests/integration.py --package target/package --redis-image redis:8.12.0-alpine
```

The harness first runs [pgTAP SQL contracts](tests/tap) for registration, transactions,
savepoints, permissions, exact receipts, quotas and control tokens. It uses Perl's
standard `prove` runner and `psql`; pgTAP is a test dependency only. Install the
matching `postgresql-<major>-pgtap` package, or pass `--pgtap-sql /path/to/pgtap.sql`
from a pgTAP source build. `--upgrade-from /path/to/previous-payload` also runs an
offline binary replacement and SQL upgrade in the private cluster. `--sql-only` runs these contracts without Docker or Redis.

Network faults, concurrent sessions, native worker crash recovery and physical
standby promotion use two Redis containers and a controllable network proxy.
The harness copies PostgreSQL into a private installation and creates disposable
clusters; it accepts no existing database connection string and does not install
files into the host PostgreSQL. Docker, OpenSSL, Perl, pgTAP and `uv` are required.
The [acceptance requirements](docs/acceptance.md) define the prerequisites,
steps and expected outcomes for each case; they do not report execution results.

[CI](.github/workflows/ci.yml) builds and tests all ten PostgreSQL/architecture
combinations, including the extracted DEB payload. `scripts/package.sh` collects
the staged pgrx files into a DEB, archive, build manifest and SHA-256 checksums.
Full pgrx target bundles are uploaded with CI artifacts. Tagging
a version matching Cargo runs the same checks before creating release assets; the tag must match
Cargo's version. Each archive installer rejects a different PostgreSQL major or
CPU architecture; PostgreSQL major upgrades require the matching new package.

On Homebrew LLVM builds, pgrx may require `CLANG_NO_DEFAULT_CONFIG=1`,
`SDKROOT="$(xcrun --show-sdk-path)"` and `LIBCLANG_PATH` pointing to LLVM's `lib`.
Never copy a library built for one PostgreSQL major or CPU architecture to another.

## License

[MIT](LICENSE).

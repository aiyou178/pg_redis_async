# Changelog

## 0.0.3 — Unreleased

- Register each Redis destination in its business database with `add_destination` and rotate its security with `set_destination_security`. Each destination independently supports ACL, password-only or no Redis AUTH, with optional verified TLS and client certificates.
- Preserve explicit no-AUTH on upgrade and logical restore. Destinations that need a password or private TLS material stay disabled until provisioned. The ABI 3 upgrade removes the credential file and its SQL interfaces.

## 0.0.2

- Publish native worker cumulative statistics after transactions and on idle
  sweeps so autovacuum and autoanalyze can observe sender-only terminal writes.
- Exercise live-sender statistics/autovacuum and record per-relation size and
  statistics in benchmark artifacts.
- Replan exact receipt lookups across concurrent terminal-partition attachment
  without splitting the active/terminal snapshot.
- Qualify restricted senders through the definer settings API without granting
  direct access to control tables.
- Account for transaction-private release credits when reducing quota limits.
- Classify RedisJSON type errors as event failures and rejected fence installs
  as fenced sessions.
- Count benchmark wait outcomes independently of successful latency samples and
  fingerprint build/workload sources before and after measurement.
- Align R22 active-row assertions with actual quota usage and public nested
  monitoring fields.
- Recreate changed internal function signatures during the direct upgrade,
  restore sender grants and pin the compatibility helper search path.
- Require eviction consent from every failing scope, skip futile cross-target
  trimming and inherit database minimum retention on unconfigured targets.
- Extend R13/R22 upgrade and pgTAP cases for signature/grant preservation,
  simultaneous terminal pressure and recent-proof retention inheritance.
- Dimension-aware, scope-specific overflow decisions; speculative applied-proof
  eviction rolls back if admission cannot succeed.
- Commit publishes only the final surviving limit per shared quota scope.
- Latched pool refill failures no longer repeatedly invalidate DNS; database
  watermark cleanup includes eligible proofs from retired targets.
- A single generated `0.0.1 -> 0.0.2` upgrade includes all schema ABI 2 changes.
- R22 native/pgTAP requirements for policy precedence, eviction rollback and
  retired history cleanup.

- Portable PG15–19 catalog tuple access, stop/start generation arbitration and
  deadline-aware waits for locally deferred targets.
- Reservation-local CAS revalidation, rollback reclamation of provisional
  scopes, serialized partial limit updates and a one-terminal-row byte minimum.
- Separate insertion/process-slot deletion ledgers and bounded database-wide
  overflow fallback, preserving target retention floors.
- Background pool creation errors wake checkouts with their original codes;
  pool close cancels pending physical handshakes as well as established drivers;
  regression fixtures use valid client certificates and resolved PG binaries.
- R19–R21 native/pgTAP/service requirements and deterministic race fixtures;
  these changes remain unbuilt and untested.

- Database-free launcher, configuration-only upgrade dumps, single-timestamp
  terminal routing and independent nonblocking partition maintenance.
- Transaction-short quota reconstruction, immediate failed-reservation undo,
  statement accounting and shared-slot reclamation for dropped DBs/extensions.
- Bootstrap witnesses surviving reply loss, control/exit wakeups, cancel-on-drop
  tasks, transient outer-SPI retry and precise pool/DNS/credential errors.
- Decimal version normalization, matching argument limits, JSON sub-path TTL
  preservation and absolute expiry without requiring PXAT.
- Redis 6.0, mTLS-negative, upgrade/restore and lifecycle regressions; full-duplex
  benchmarks with an independent unextended postmaster and latch/poll comparison.

- Dedicated continuously driven Redis I/O thread, bounded channels, self-pipe wakeups,
  multi-identity pipelines and disjoint-key target concurrency.
- Coalesced transactional dirty keys alongside exact receipted enqueue.
- Atomic transaction/savepoint quota reservations, explicit overflow modes,
  configurable retention and adaptive cleanup of partitioned terminal receipts.
- Read-only projection execution, distinct diagnostics, explicit canonical guards,
  target-level handling of wrapped infrastructure/ACL errors and SPI-abort backoff.
- Configurable pools/timeouts, managed-Redis policy checks, opt-in cache bootstrapping,
  password-only AUTH, mTLS and private symlinked credentials.
- Latch-driven receipt/control waits, portable role policies, receipt privacy,
  configurable sender role and expanded monitoring/command vocabulary.
- ABI-based stopped/paused additive upgrades preserving queued/dead work,
  work-aware graceful scheduling and standby qualification guards.
- Review regression cases and disposable-topology benchmark entry points;
  current changes have not been built or tested.

## 0.0.1 — 2026-11-28

- Initial PostgreSQL 15–19 extension: transactional logged outbox, exact per-target receipts,
  independent Redis delivery and fresh SQL projections.
- Redis session fencing, bounded retries, dead-letter replay, quotas and lifecycle controls.
- English and Chinese documentation.
- Native Linux amd64/arm64 CI, DEB payload acceptance and tag-triggered package releases.
- pgTAP SQL contracts with separate real-service concurrency and fault acceptance.

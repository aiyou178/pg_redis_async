# Changelog

## 0.2.0 — Unreleased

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

# Changelog

## 0.0.2 — Unreleased

- Per-target bb8 connection pools with transactional min/max configuration and shared-epoch fencing.
- Configurable database-wide applied/retired retention, bounded cleanup and logical configuration restore.
- Offline 0.0.1 SQL upgrade, preserving existing targets, receipts and quotas.
- Clarify current-business-database installation and client/server Redis compatibility checks.

## 0.0.1 — 2026-11-28

- Initial PostgreSQL 15–19 extension: transactional logged outbox, exact per-target receipts,
  independent Redis delivery and fresh SQL projections.
- Redis session fencing, bounded retries, dead-letter replay, quotas and lifecycle controls.
- English and Chinese documentation.
- Native Linux amd64/arm64 CI, DEB payload acceptance and tag-triggered package releases.
- pgTAP SQL contracts with separate real-service concurrency and fault acceptance.

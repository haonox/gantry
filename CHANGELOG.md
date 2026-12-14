# Changelog

## [v0.1.0] — 2026-12-14

First public release of Gantry, a Redis-backed distributed task queue for Go.

### Added

- Typed JSON tasks, per-job timeouts and attempt budgets, and named queues with exact task routing.
- Immediate or delayed enqueue with optional idempotency keys and configurable deduplication windows.
- Concurrent workers with bounded claims, renewable leases, per-job execution authorization, and graceful shutdown.
- Automatic retries with backoff, permanent errors, and dead-job inspection, replay, and removal.
- Short-lived settlement receipts, queue health snapshots, and worker statistics.

### Compatibility

Use Go 1.26+ and Redis 7+ with scripting enabled. Delivery is at least once.
This release uses the `gantry:v4:` Redis key prefix. If you ran an untagged
build with a different prefix, drain its queues and reconcile delayed jobs,
dead jobs, and idempotency keys before switching. There is no automatic migration.

[v0.1.0]: https://github.com/haonox/gantry/releases/tag/v0.1.0

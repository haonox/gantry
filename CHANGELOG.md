# Changelog

## [v0.2.0] — 2026-12-30

### Added

- `Queue.Inspect(ctx, id)` reads a single job's state, counters, and timestamps without fetching its payload or changing the queue. Completed and removed jobs have no retained record.
- `Queue.Cancel(ctx, id, generation)` prevents future execution grants for a pending job. Cancellation receipts last 60 seconds. The producer deduplication window still applies.
- `WorkerStats.Canceled` counts verified lease revocations.

### Upgrading from v0.1.0

The Redis key prefix remains `gantry:v4:`. No data migration is required.
Upgrade workers before enabling cancellation so they recognize revoked leases.
Inspection requires `EVALSHA_RO` and `EVAL_RO` permissions. Cancellation of a
ready job uses `LREM` and scans the list up to the target ID.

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

[v0.2.0]: https://github.com/haonox/gantry/releases/tag/v0.2.0
[v0.1.0]: https://github.com/haonox/gantry/releases/tag/v0.1.0

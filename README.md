# Gantry

Gantry is a Go library for running typed background jobs on Redis. Define a task once, enqueue a Go value and register a typed handler. Tasks that share a queue also share the worker's concurrency limit.

**Milestone 3** adds batched lease renewal, bounded shutdown, transport recovery and queue statistics. The v3 key space now includes phase indexes. See the [upgrade notes](#upgrade-from-milestone-2) before mixing versions. The API is still under development.

- [Gantry Reliability Specification](docs/reliability.md) describes the reliability contract and acceptance tests in Chinese.
- [原型设计与 asynq 阅读笔记](docs/design.zh-CN.md) records the original v1 design.

## Try it locally

Use Go 1.26 or newer and a running Redis instance. The [email example](examples/email/main.go) defaults to `127.0.0.1:6379`. Set `REDIS_ADDR` to change it. The workers only print deliveries. Start the mail worker in one terminal.

```sh
go run ./examples/email worker mail
```

In another terminal, enqueue two task types and repeat the receipt request.

```sh
go run ./examples/email welcome reader@example.com
go run ./examples/email receipt order-42 reader@example.com
go run ./examples/email receipt order-42 reader@example.com
```

Both receipt requests return the same ID. The mail worker prints one welcome and one receipt. Changing the recipient for the same order triggers an idempotency conflict. To override the welcome route, run the following commands. Press Ctrl+C to stop each worker.

```sh
go run ./examples/email urgent reader@example.com
go run ./examples/email stats urgent
go run ./examples/email worker urgent
```

## Use the default queue

The application owns the Redis client and closes it after its workers stop. The example disables automatic Redis command retries with `MaxRetries: -1` so Gantry can handle uncertainty at the protocol level.

```go
type Welcome struct {
    UserID int64 `json:"user_id"`
}

var welcome = gantry.Define[Welcome]("email.welcome.v1")

func enqueue(ctx context.Context, rdb *redis.Client) (string, error) {
    client := gantry.NewClient(rdb)
    return welcome.Enqueue(ctx, client, Welcome{UserID: 42})
}

func serve(ctx context.Context, rdb *redis.Client) error {
    client := gantry.NewClient(rdb)
    w, err := gantry.NewWorker(client, gantry.WorkerOptions{Concurrency: 8},
        welcome.Handle(func(ctx context.Context, job gantry.Job[Welcome]) error {
            log.Printf("job=%s user=%d", job.ID, job.Payload.UserID)
            return nil
        }),
    )
    if err != nil {
        return err
    }
    return w.Run(ctx)
}
```

A task name identifies its JSON schema across processes. Use a new name for an incompatible schema change. A worker accepts multiple `task.Handle(...)` registrations. All workers on the same queue should handle every task sent there. Empty registrations, duplicate task names and invalid settings fail at construction.

## Route and deduplicate requests

```go
client, err := gantry.NewClientWith(rdb, gantry.ClientOptions{
    Namespace:    "shop",
    DefaultQueue: "normal",
    Routes:       []gantry.Route{welcome.RouteTo("mail")},
})
if err != nil {
    return err
}

id, err := welcome.EnqueueWith(ctx, client, Welcome{UserID: 42}, gantry.EnqueueOptions{
    Delay:               10 * time.Minute,
    MaxAttempts:         3,
    Timeout:             30 * time.Second,
    IdempotencyKey:      "signup/42",
    DeduplicationWindow: 24 * time.Hour,
})
```

| Destination | Producer | Worker |
| --- | --- | --- |
| `client` | Exact task name route, then the default queue | Only the default queue |
| `client.Queue("mail")` | Always `mail` | Only `mail` |

The initial namespace and queue are both `default`. The route table is copied at construction. Use an explicit queue for a one-off override. Keep compatible consumers on old queues when changing routes. Retries, recovery and replay keep the original queue, JSON, creation time and execution policy.

- Without a key, each enqueue creates a new job. With a key, the scope is **namespace, resolved queue, task name and business key**. Changing queues creates an independent request.
- Matching JSON bytes, effective timeout, attempt budget, relative delay and deduplication window return the original ID. A mismatch returns `gantry.ErrIdempotencyConflict`. Use deterministic JSON encoders. Retries preserve the original due time.
- Bindings stay active until completion or death, then last another 24 hours by default. Discarding a dead job leaves the window intact. Expiry is checked on access. New enqueues and claims each remove up to 32 expired entries, so idle queues may retain expired records until activity resumes.
- If `errors.Is(err, gantry.ErrOutcomeUnknown)`, the returned candidate ID does not prove acceptance. Retry with the same business key, destination and request within the window. Producer deduplication cannot prevent repeated external side effects.

## Execution and recovery

| Handler outcome | Queue behavior |
| --- | --- |
| Returns nil | Acknowledge and remove the job |
| Returns an error or panics | Retry with exponential backoff and jitter, then move to the dead queue after the last attempt |
| Returns an error wrapping `gantry.ErrNoRetry` | Move directly to the dead queue |
| Loses its lease | Reject stale writes and recover on a subsequent claim, subject to the attempt budget |
| Returns an error during shutdown | Keep the granted attempt and follow the failure policy. Only deliveries released before Start are free |

The default budget is five execution grants including the first, with a 30-minute timeout per attempt. Use `gantry.DefineWith[T](name, gantry.TaskOptions{...})` to set defaults or override them at enqueue time. Claim creates a fresh delivery token. After JSON decoding, Start grants one attempt. Only then does Gantry invoke the handler. A crash after Start may consume a grant even if user code has not yet run. Invalid payloads go directly to Dead without a grant. An unknown task is deferred by five seconds. The third miss or a miss at least 60 seconds after the first sends it to Dead without consuming an attempt.

Inspect recent failures with `q.Dead(ctx, 20)`. Pass the observed generation to `q.Replay(ctx, job.ID, job.Generation)` or `q.Discard(ctx, job.ID, job.Generation)`. Omitting the generation targets generation 1 only. A stale generation on a dead job returns `ErrConflict`. Replay preserves the ID and delivery count, advances the generation and resets attempt and recovery counts. Replay restores the original binding unless another job owns it, in which case it returns `ErrIdempotencyConflict`. By default, dead jobs retain their payload, current error and one previous generation summary until resolved. Avoid putting secrets in either.

## Worker lifecycle

```go
w, err := gantry.NewWorker(client.Queue("mail"), gantry.WorkerOptions{
    Concurrency:     8,
    LeaseDuration:   30 * time.Second,
    MaxPollInterval: 500 * time.Millisecond,
    DrainTimeout:    20 * time.Second,
    ShutdownTimeout: 30 * time.Second,
}, welcome.Handle(handleWelcome))
if err != nil {
    return err
}
err = w.Run(ctx)
stats := w.Stats()
log.Printf("claims=%d in_flight=%d lost=%d", stats.Claims, stats.InFlight, stats.LeaseLosses)
return err
```

The default concurrency is one. A delivery uses its slot through decoding, execution and settlement. A handler ignoring cancellation still occupies its slot. A worker can run again after it stops. Overlapping calls return `gantry.ErrWorkerRunning`.

1. Cancel the context passed to `Run` to stop intake. Workers release deliveries that have not started and allow active handlers to finish with lease renewal.
2. After `DrainTimeout` the worker cancels remaining handler contexts. The default is two thirds of the total shutdown budget. Handlers should respect cancellation and make external side effects idempotent.
3. At `ShutdownTimeout` (30 seconds by default, **including** drain), the worker stops initiating writes and returns `gantry.ErrShutdownTimeout` if work remains. Go cannot forcibly stop handler code. Late results are ignored. Existing Redis commands can still have an uncertain outcome. Set the process termination grace period above this budget.

`w.Stats()` samples process-local counters without a Redis round trip. Individual fields can change between reads. `Reserved` includes pending and uncertain claims. `InFlight` counts known deliveries, including `Executing` and `Settling`. Handler and settlement times accumulate across runs of the same worker. Compare `SubmissionAttempts`, `Confirmed` and `ReceiptHits` when investigating a lost reply. Retries and hits are local observations. Diagnostic logs use a bounded buffer of 64 events. The worker counts full-buffer drops and logger panics in `DroppedLogs`.

## Inspect queue health

Run `go run ./examples/email stats mail` from another terminal. The command can run without a worker. It reads a single queue using the same namespace as the producers.

```go
q := client.Queue("mail")
stats, err := q.Stats(ctx)
if err != nil {
    return err
}
backlog := stats.Ready + stats.Due
log.Printf("backlog=%d active=%d dead=%d", backlog, stats.Leased+stats.Running, stats.Dead)
if stats.OldestReadyAge > time.Minute || stats.DueLag > time.Minute || stats.ExpiredLeases > 0 {
    log.Print("check worker capacity and Redis connectivity")
}
```

`q.Stats(ctx)` reads an atomic snapshot using Redis time. The query does no maintenance and returns a fixed number of values regardless of queue depth. It reads counts and index heads without scanning jobs or fetching payloads.

| Fields | Interpretation |
| --- | --- |
| `Ready`, `Scheduled`, `Retrying`, `Leased`, `Running`, `Dead` | Six disjoint phase counts. Leased jobs are waiting for Start. Running includes jobs awaiting settlement. |
| `Due`, `DueLag`, `NextDueAt` | Due is the overdue subset of scheduled and retrying jobs. Lag measures time past the earliest due time. The timestamp is zero when there are no delayed jobs. |
| `ExpiredLeases` | Subset of leased and running jobs awaiting recovery. |
| `OldestReadyAge`, `OldestDeadAge` | Age since entering the current state. A replay resets the ready wait. Empty indexes report zero. |
| `ObservedAt` | Time of the snapshot on the Redis server. |

Choose alert thresholds based on service goals. The example reports lag above one minute, expired leases or 100 dead jobs. Keep job IDs, payloads and business keys out of metric labels.

## Delivery and operations

- Design handlers for **at-least-once delivery**. A crash after an external side effect and before acknowledgment can repeat the effect. Use a business key or job ID for idempotency.
- A worker renews a 30-second lease every 10 seconds by default in groups of up to 64. Redis checks each grant separately. A blocked or failed request cannot extend a local deadline. Ten lease recoveries in one generation end automatic recovery.
- Polling adapts to known due times, lease expirations and the maximum idle interval (500 ms by default). Recovery, promotion and cleanup run during claims. A queue without available workers will retain its backlog.
- Temporary storage errors trigger bounded backoff. A claim with an unknown outcome reserves its slot for one lease, which can delay recovery for a single-slot worker. Start and settlement retry transport failures with the same credential within the safe write budget. A 60-second receipt preserves the accepted outcome and retry time. On an ambiguous submission the worker checks the receipt without re-executing the handler. Claim markers live for at least 60 seconds or the original lease, whichever is longer.
- Protocol errors, invalid credentials and a closed pool stop intake. Inspect the error from `Run`. The [example](examples/email/main.go) sets `MaxRetries: -1` to disable transparent client retries and handles SIGINT and SIGTERM.
- **Automatic dead-job deletion is opt-in.** `WorkerOptions.DeadRetention` sets a maximum age and `MaxDeadJobs` sets a count target. Each defaults to zero (disabled). Workers permanently delete the oldest entries that exceed either rule, up to 32 per poll across both rules. This is a soft limit because cleanup requires polling. A worker logs a warning when it observes the count crossing 80% of its target. Monitor `DeadRemoved` and configure all workers on a queue consistently. Replay removes a job from the dead index. Cleanup leaves the business key's deduplication window intact.
- Use a Redis instance with sufficient memory, no key eviction and a persistence policy appropriate for the workload. Keep the `gantry:v3:` namespace private. The hash tag joins the unpadded base64url encodings of the namespace and queue name with a colon. Fault tests cover AOF restart, a synchronized replica promotion and slot validation on a cluster-enabled node. Asynchronous replication may lose writes that had not reached the promoted node. Multi-shard failover and automatic endpoint discovery require separate deployment tests.

## Upgrade from Milestone 2

Stop old producers and drain active workers before deploying this version. Existing v3 jobs remain consumable. New scripts maintain one additional index entry per non-dead job. Old writers cannot maintain these indexes. Avoid running older workers against newly indexed jobs. Until older ready, delayed and active entries transition or drain, `Stats` can return an incomplete-index error. Treat that error as unknown queue health. Dead jobs retained from Milestone 2 can be replayed normally.

## Upgrade from Milestone 1

Replace `gantry.New[T]` with a client and named task. Move the per-attempt timeout from worker options to the task definition. Replace `q.Run` with `gantry.NewWorker(q, opts, task.Handle(handler))` and `w.Run(ctx)`.

The v3 layout requires task metadata absent in v1 and v2. Stop old producers and use the matching old workers to drain ready, running, delayed and retrying jobs. Resolve or separately migrate dead jobs before retiring old workers. Gantry leaves older keys untouched and performs no automatic migration.

## Develop

Put `redis-server` on PATH (Redis 7 or newer for the full test suite). Tests use temporary directories, private Unix sockets and loopback ports for replication and Cluster. They never use `REDIS_ADDR`. Integration tests skip if the binary is missing. Run without `-short` for the full suite.

```sh
go test -race ./...
go vet ./...
go test -run '^$' -bench RoundTrip -benchmem .
go test -race -count=1 -v -run 'Redis|ClusterScriptSlots' ./...
GANTRY_STRESS_WAVES=40 go test -race -count=1 -v -run '^TestWorkerResourceBounds$' .
```

The benchmark measures one sequential enqueue, claim, Start and acknowledgment with a receipt on a local Unix socket. It excludes handler execution, idle waiting and network latency between hosts.


The resource test runs six waves by default. Each wave holds 70 concurrent jobs with 32 KiB payloads through at least two renewal cycles using a two-connection worker pool. It checks slot ownership, stale leases, post-drain goroutine counts and live heap after GC. The heap and goroutine thresholds are regression checks for this workload. Measure production capacity separately.

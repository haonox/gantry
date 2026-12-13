# Gantry

Gantry is a Go library for running typed background jobs on Redis. Define a task once, enqueue a Go value and register a typed handler. Tasks that share a queue also share the worker's concurrency limit.

**Milestone 2** introduces `Task[T]`, shared queues, producer routing and optional idempotency keys. The API and storage layout are still under development.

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

Inspect recent failures with `q.Dead(ctx, 20)`. Pass the observed generation to `q.Replay(ctx, job.ID, job.Generation)` or `q.Discard(ctx, job.ID, job.Generation)`. Omitting the generation targets generation 1 only. A stale generation on a dead job returns `ErrConflict`. Replay preserves the ID and delivery count, advances the generation and resets attempt and recovery counts. Replay restores the original binding unless another job owns it, in which case it returns `ErrIdempotencyConflict`. Dead jobs retain their payload, current error and one previous generation summary until resolved. Avoid putting secrets in either.

## Delivery and operations

- Design handlers for **at-least-once delivery**. If a worker exits after a side effect and before acknowledgment, another worker can repeat the effect. Use a business key or job ID for idempotency.
- Redis tracks leases and due times. A worker renews a 30-second lease every 10 seconds by default. Recovery and promotion happen during claims. With no workers, jobs stay in Redis until consumption resumes. Ten lease recoveries in one generation end automatic recovery.
- Start and settlement can be retried with the same credential. A 60-second receipt records the first accepted outcome, including the original retry time. The worker makes at most three submission attempts and a read-only check on uncertainty. It never reruns a handler to retry an ACK. Claim markers live for at least 60 seconds or the original lease, whichever is longer. Size Redis for these temporary records even when the ready queue is empty.
- `Run` defaults to one handler and a 500 ms maximum idle poll interval. Cancellation stops new claims and signals active handlers. Handlers must honor their contexts since Go cannot forcibly stop them.
- A claim error, unresolved protocol failure or uncertain submission stops intake and returns an error after active handlers return. Check `errors.Is(err, gantry.ErrOutcomeUnknown)` when a write may have taken effect. Supervise the process or restart with backoff. Renewal and settlement errors are logged through `slog`. A lost reply can leave the operation outcome unknown. The example disables automatic Redis command retries to avoid silently repeating claims.
- Use a Redis instance with sufficient memory, no key eviction and a persistence policy appropriate for the workload. Keep the `gantry:v3:` namespace private. Its hash tag joins the unpadded base64url encodings of the namespace (`default`) and the queue name with a colon. Tests use standalone Redis. Cluster failover and persistence under failure have not been validated.

## Upgrade from Milestone 1

Replace `gantry.New[T]` with a client and named task. Move the per-attempt timeout from worker options to the task definition. Replace `q.Run` with `gantry.NewWorker(q, opts, task.Handle(handler))` and `w.Run(ctx)`.

The v3 layout requires task metadata absent in v1 and v2. Stop old producers and use the matching old workers to drain ready, running, delayed and retrying jobs. Resolve or separately migrate dead jobs before retiring old workers. Gantry leaves older keys untouched and performs no automatic migration.

## Develop

With `redis-server` on PATH, tests start private Redis processes using temporary Unix sockets. Integration tests skip if the binary is missing.

```sh
go test -race ./...
go vet ./...
go test -run '^$' -bench RoundTrip -benchmem .
```

The benchmark measures one sequential enqueue, claim, Start and acknowledgment with a receipt on a local Unix socket. It excludes handler execution, idle waiting and network latency between hosts.

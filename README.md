# Gantry

Gantry is a Go library for running typed background jobs on Redis. A producer and any number of worker processes share a queue name and a JSON schema. Each worker sets its own concurrency limit.

**Milestone 1.** The current API still uses `Queue[T]`. Redis now grants execution separately from delivery. The public API and storage layout may change.

**Upgrading from the prototype:** workers use a separate `gantry:v2:` key space. They never read or migrate `gantry:v1:` jobs. Stop old producers and drain or explicitly migrate ready, active, scheduled and dead jobs before retiring old workers.

- [Gantry Reliability Specification](docs/reliability.md) covers the proposed architecture, failure semantics and acceptance tests (in Chinese).
- [原型设计与 asynq 阅读笔记](docs/design.zh-CN.md) records the original v1 design for comparison.

## Try it locally

Use Go 1.26 or newer and a local Redis instance. The example defaults to `127.0.0.1:6379`. Set `REDIS_ADDR` to use another address.

```sh
go run ./examples/email enqueue reader@example.com
go run ./examples/email worker
```

The worker prints the same job ID after the one-second delay has elapsed. It does not send email. Press Ctrl+C to stop it. Start more workers in other terminals to share the queue.

## Use the library

The application owns the Redis client. Pass a client configured for your deployment and close it after all workers stop. The [complete example](examples/email/main.go) shows client setup and shutdown.

```go
type Welcome struct {
    UserID int64 `json:"user_id"`
}

q, err := gantry.New[Welcome](client, "welcome.v1")
if err != nil {
    return err
}

// In the producer
id, err := q.Enqueue(ctx, Welcome{UserID: 42})
if err != nil {
    return fmt.Errorf("enqueue %s: %w", id, err)
}

// In the worker process, bind the same queue name and type
return q.Run(ctx, gantry.WorkerOptions{Concurrency: 8},
    func(ctx context.Context, job gantry.Job[Welcome]) error {
        return sendWelcome(ctx, job.Payload.UserID, job.ID)
    })
```

For delayed jobs or an explicit attempt budget, use `EnqueueWith`.

```go
id, err := q.EnqueueWith(ctx, Welcome{UserID: 42}, gantry.EnqueueOptions{
    Delay:       10 * time.Minute,
    MaxAttempts: 3,
})
```

| Handler outcome | Queue behavior |
| --- | --- |
| Returns nil | Acknowledge and remove the job |
| Returns an error or panics | Retry with exponential backoff and jitter, then move to the dead queue after the last attempt |
| Returns an error wrapping `gantry.ErrNoRetry` | Move directly to the dead queue |
| Loses its lease | Reject stale writes and recover on a subsequent claim, subject to the attempt budget |
| Returns an error during shutdown | Keep the granted attempt and follow the failure policy. Only deliveries released before Start are free |

The default budget is five execution grants including the first. Claim creates a fresh delivery token. After JSON decoding, Start grants one attempt. Only then does Gantry invoke the handler. A crash after Start may consume a grant even if user code has not yet run. Invalid payloads go directly to Dead without a grant.

Inspect recent failures with `q.Dead(ctx, 20)`. Pass the observed generation to `q.Replay(ctx, job.ID, job.Generation)` or `q.Discard(ctx, job.ID, job.Generation)`. Omitting the generation targets generation 1 only. A stale generation on a dead job returns `ErrConflict`. Replay preserves the ID and delivery count, advances the generation and resets attempt and recovery counts. Dead jobs retain their payload and error until resolved. Avoid putting secrets in either.

## Delivery and operations

- Design handlers for **at-least-once delivery**. If a worker exits after a side effect and before acknowledgment, another worker can repeat the effect. Use a business key or job ID for idempotency. Separate enqueue calls generate separate IDs. Producer idempotency keys are planned for Milestone 2.
- Redis tracks leases and due times. A worker renews a 30-second lease every 10 seconds by default. Recovery and promotion happen during claims. With no workers, jobs stay in Redis until consumption resumes. Ten lease recoveries in one generation end automatic recovery.
- Start and settlement can be retried with the same credential. A 60-second receipt records the first accepted outcome, including the original retry time. The worker makes at most three submission attempts and a read-only check on uncertainty. It never reruns a handler to retry an ACK. Claim markers live for at least 60 seconds or the original lease, whichever is longer. Size Redis for these temporary records even when the ready queue is empty.
- `Run` defaults to one handler, a 30-minute per-attempt context timeout and a 500 ms maximum idle poll interval. Cancellation stops new claims and signals active handlers. Handlers must honor their contexts since Go cannot forcibly stop them.
- A claim error, unresolved protocol failure or uncertain submission stops intake and returns an error after active handlers return. Check `errors.Is(err, gantry.ErrOutcomeUnknown)` when a write may have taken effect. Supervise the process or restart with backoff. Renewal and settlement errors are logged through `slog`. A lost reply can leave the operation outcome unknown. The example disables automatic Redis command retries to avoid silently repeating claims.
- Use a Redis instance with sufficient memory, no key eviction and a persistence policy appropriate for the workload. Keep the `gantry:v2:` namespace private. Its hash tag joins the unpadded base64url encodings of the namespace (`default`) and the queue name with a colon. Tests use standalone Redis. Cluster failover and persistence under failure have not been validated.

## Develop

With `redis-server` on PATH, tests start private Redis processes using temporary Unix sockets. Integration tests skip if the binary is missing.

```sh
go test -race ./...
go vet ./...
go test -run '^$' -bench RoundTrip -benchmem .
```

The benchmark measures one sequential enqueue, claim, Start and acknowledgment with a receipt on a local Unix socket. It excludes handler execution, idle waiting and network latency between hosts.

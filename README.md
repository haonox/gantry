# Gantry

[![Test](https://github.com/haonox/gantry/actions/workflows/test.yml/badge.svg?branch=main)](https://github.com/haonox/gantry/actions/workflows/test.yml)
[![Go Reference](https://pkg.go.dev/badge/github.com/haonox/gantry.svg)](https://pkg.go.dev/github.com/haonox/gantry)
[![Release](https://img.shields.io/github/v/release/haonox/gantry)](https://github.com/haonox/gantry/releases)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

**English** · [简体中文](README.zh-CN.md)

Gantry is a distributed task queue for Go backed by Redis. Define a task with a Go type, enqueue a value, and run the handler in another process. The compiler checks the payload type at both ends.

- **One definition per task.** Give the JSON payload a stable name and set its timeout and retry budget once.
- **Separate queues for separate workloads.** Route by task name or choose a queue for a single job. Run more workers on the queues that need them.
- **Recovery after interruptions.** Workers renew leases, reject stale results, and check a short-lived receipt if a commit reply is lost.
- **Manage jobs from Go.** Inspect a job by ID, cancel pending work, or replay a dead job after a fix.

Gantry provides **at-least-once delivery**. A worker can crash after sending an email but before confirming completion. Use a stable business key for external effects that must happen only once.

## Quick start

Use Go 1.26+ and Redis 7+ with Lua scripting enabled. The example uses a local Redis at `127.0.0.1:6379` and prints deliveries. It sends no email.

```sh
mkdir gantry-demo && cd gantry-demo
go mod init example.com/gantry-demo
go get github.com/haonox/gantry@v0.2.0
```

Save this as `main.go`. The worker and producer share the same `welcome` definition.

```go
package main

import (
	"context"
	"log"
	"os"
	"os/signal"

	"github.com/haonox/gantry"
	"github.com/redis/go-redis/v9"
)

type Welcome struct {
	To string `json:"to"`
}

var welcome = gantry.Define[Welcome]("email.welcome.v1")

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	rdb := redis.NewClient(&redis.Options{Addr: "127.0.0.1:6379", MaxRetries: -1})
	defer rdb.Close()
	mail := gantry.NewClient(rdb).Queue("mail")

	if len(os.Args) == 2 {
		id, err := welcome.Enqueue(ctx, mail, Welcome{To: os.Args[1]})
		if err != nil {
			log.Printf("enqueue failed: %v", err)
			return
		}
		log.Printf("queued %s", id)
		return
	}

	w, err := gantry.NewWorker(mail, gantry.WorkerOptions{Concurrency: 4},
		welcome.Handle(func(ctx context.Context, job gantry.Job[Welcome]) error {
			log.Printf("job=%s attempt=%d welcome %s", job.ID, job.Attempt, job.Payload.To)
			return nil
		}),
	)
	if err != nil {
		log.Print(err)
		return
	}
	if err := w.Run(ctx); err != nil {
		log.Print(err)
	}
}
```

Start a worker in one terminal.

```sh
go run .
```

In a second terminal, run the producer from the same directory.

```sh
go run . alice@example.com
```

The worker prints `job=<id> attempt=1 welcome alice@example.com`. The ID matches the producer's log. Press Ctrl+C in the worker terminal to stop taking jobs and let active handlers finish.

The [email example](examples/email/main.go) also shows multiple task types, routing, delayed jobs, and queue statistics. Run it from a clone of this repository. Set `REDIS_ADDR` to change the Redis address.

## Route and schedule jobs

Use `DefineWith[T]` for task defaults and `EnqueueWith` for a single submission. Add the following function to the example and import `time`.

```go
func schedule(ctx context.Context, rdb *redis.Client) error {
	client, err := gantry.NewClientWith(rdb, gantry.ClientOptions{
		Namespace: "shop",
		Routes:    []gantry.Route{welcome.RouteTo("mail")},
	})
	if err != nil {
		return err
	}

	id, err := welcome.EnqueueWith(ctx, client, Welcome{To: "alice@example.com"},
		gantry.EnqueueOptions{
			Delay:          5 * time.Minute,
			MaxAttempts:    3,
			IdempotencyKey: "signup/42",
		})
	if err != nil {
		return err
	}
	log.Printf("scheduled %s", id)
	return nil
}
```

Pass `client.Queue("mail")` from this namespace to `NewWorker`. A producer using `client` follows exact task-name routes, then the default queue. A worker using `client` consumes only the default queue. An explicit queue always selects that queue. The default namespace and queue are both `default`.

**Retries of a producer request.** Within a namespace, queue, and task, the same key and equivalent request return the original ID. Gantry compares the JSON bytes, timeout, attempt budget, delay, and deduplication window. A change returns `ErrIdempotencyConflict`. The key stays bound while active and for 24 hours after completion, cancellation, or transition to dead by default.

If `errors.Is(err, gantry.ErrOutcomeUnknown)`, the returned ID is only a candidate. Retry with the same key, payload, destination, and options. Without a key, a new call can create another job. Producer deduplication and handler idempotency protect different operations.

## Delivery and recovery

```mermaid
flowchart LR
    A[Enqueue] --> B[Ready]
    A -->|Delay| C[Scheduled]
    C -->|Due| B
    B -->|Claim| D[Leased]
    D -->|Decode and start| E[Running]
    E -->|ACK| F[Completed]
    E -->|Retryable error| G[Retrying]
    G -->|Due| B
    E -->|Permanent error or exhausted budget| H[Dead]
    H -->|Replay| B
```

- **Attempts.** A claim reserves a job. After decoding, Redis authorizes one attempt before the handler runs. A crash after authorization can consume that attempt. Invalid JSON goes directly to Dead. Workers on the same queue should register all its task types. Use a new task name for incompatible JSON changes.
- **Retries.** Errors and panics trigger exponential backoff with jitter. Return or wrap `gantry.ErrNoRetry` for a permanent failure. A delay is the earliest eligible time. Actual execution depends on worker capacity.
- **Leases.** Redis rejects results from an expired owner. Another worker can recover the job on a subsequent claim. Recovery and promotion need a worker with free capacity. If a commit reply is lost, a 60-second receipt lets the worker check the result without rerunning the handler. Missing evidence leaves the outcome unknown.
- **Shutdown.** Cancel the context passed to `Run` to stop intake. Workers renew leases while draining, then cancel remaining handlers. At the final deadline `Run` returns `ErrShutdownTimeout` if jobs are still active. Handlers must honor cancellation. Go cannot forcibly stop them.

## Inspect a job by ID

Call `info, found, err := q.Inspect(ctx, id)` on the queue that received the job. Check `err` first. If `found` is false, the queue has no retained record for that ID. Completion, cancellation, discard, and dead-job cleanup all remove records. **Absence cannot confirm success or rule out an earlier enqueue.** An idempotency key can still return the original ID.

`info.State` identifies the current phase. Use `ReadySince` for ready jobs, `DueAt` for scheduled jobs and retries, `LeaseExpiresAt` for leased and running jobs, and `FailedAt` for dead jobs. Compare these times with `ObservedAt`, the Redis time of the snapshot. Inspection leaves overdue jobs and expired leases untouched. The response excludes payloads, failure text, and private keys or tokens.

From a checkout, stop the example workers, enqueue a welcome email, then replace `JOB_ID` with the printed ID.

```sh
go run ./examples/email welcome alice@example.com
go run ./examples/email inspect mail JOB_ID
```

Inspection uses `EVALSHA_RO` and `EVAL_RO`. Read from the primary for a current view. A replica can lag behind.

## Cancel a job before execution

When an order is paid, call `ok, err := q.Cancel(ctx, id, generation)` on the queue holding the delayed order-close job. Use the generation you intend to cancel. Omitting it targets generation 1, so an old request cannot cancel a replay. You can cancel directly without calling `Inspect` first.

Redis decides whether cancellation or execution authorization wins. Ready, scheduled, retrying, and leased jobs can be canceled. Cancellation prevents future starts of that generation. It cannot interrupt an authorized handler or undo an earlier attempt. The order-close handler should still check the payment status.

| Result | Meaning |
| --- | --- |
| `true, nil` | Cancellation confirmed. A repeat within 60 seconds returns the same confirmation without extending the receipt. |
| `false, nil` | No job or matching receipt remains. The outcome is unknown. |
| `ErrConflict` | The job is running, dead, or in a different generation. |
| `ErrOutcomeUnknown` | Redis may have applied the write. Retry with the same ID and generation only if you still want to cancel a subsequent retry of that generation. |

Check errors with `errors.Is`. Cancellation removes the job from `Inspect` and starts the configured deduplication window. An equivalent enqueue during that window returns the original ID without scheduling new work.

With the example worker stopped, use the ID from the previous example. Run the command twice to see the receipt in action.

```sh
go run ./examples/email cancel mail JOB_ID 1
```

Upgrade workers before enabling cancellation. `w.Stats().Canceled` counts only leased deliveries for which this worker verified a matching revocation. Canceling a ready job uses `LREM` to scan the FIFO list up to that ID. Frequent cancellations in long ready queues can delay other Redis operations.

## Operating a queue

| Setting | Default | What to consider |
| --- | --- | --- |
| `Concurrency` | 1 | Per worker. A slot stays occupied through settlement. |
| `ClaimBatchSize` | 4 | Range 1–32. Claims use only free slots and never wait to fill a batch. |
| `MaxAttempts` / `Timeout` | 5 / 30 min | Includes the first attempt. The timeout applies to each attempt. |
| `LeaseDuration` | 30 s | Renewed every third of the lease. |
| `MaxPollInterval` | 500 ms | Lower it for sparse, latency-sensitive queues at the cost of more idle polls. |
| `DrainTimeout` / `ShutdownTimeout` | 20 s / 30 s | The total shutdown budget includes the drain period. |
| `DeadRetention` / `MaxDeadJobs` | Disabled | Enabling either permanently removes old dead jobs during polling. Configure all workers on a queue consistently. |

Use `q.Stats(ctx)` for a Redis snapshot. Watch `OldestReadyAge`, `DueLag`, `ExpiredLeases`, and `Dead`. Use `w.Stats()` for local counters such as `LeaseLosses`, `ReceiptHits`, and `Unconfirmed`.

Use `q.Dead(ctx, 20)` to inspect the 20 most recent dead jobs. The limit can be 1–100. After reviewing a job, use `q.Replay(ctx, job.ID, job.Generation)` to start a new generation with the same ID and a fresh attempt budget, or `q.Discard(ctx, job.ID, job.Generation)` to remove it. Passing the observed generation protects against stale administrative actions. Treat payloads and stored errors as sensitive.

**Redis setup.** The application owns the Redis client. Disable transparent retries with `MaxRetries: -1` and close the client after workers stop. Reserve the `gantry:v4:` key space, prevent eviction, and choose persistence and replication settings for your durability requirements. If a failover loses acknowledged writes, it can also lose jobs, leases, or deduplication records. Each queue uses one Redis hash slot.

## Project

[Go reference](https://pkg.go.dev/github.com/haonox/gantry) · [Changelog](CHANGELOG.md) · [Contributing](CONTRIBUTING.md) · [Issues](https://github.com/haonox/gantry/issues)

Gantry is in the v0 series. Review the changelog before upgrading. Released under the [MIT License](LICENSE).

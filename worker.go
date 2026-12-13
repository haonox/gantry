package gantry

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/haonox/gantry/internal/protocol"
	"github.com/haonox/gantry/internal/worker"
)

// ErrNoRetry can be wrapped by a handler to send a job straight to Dead.
var ErrNoRetry = worker.ErrNoRetry

// Handler processes one delivery. Handlers should honor context cancellation
// and make external side effects idempotent.
type Handler[T any] func(context.Context, Job[T]) error

// WorkerOptions configures one call to Run. Zero values select defaults.
type WorkerOptions struct {
	Concurrency     int           // Maximum active handlers, default 1.
	Lease           time.Duration // Renewed every third of the lease, default 30 seconds.
	Timeout         time.Duration // Per-attempt context timeout, default 30 minutes.
	MaxPollInterval time.Duration // Maximum idle wait, default 500 ms.
	Logger          *slog.Logger  // Defaults to slog.Default().
}

func (o *WorkerOptions) defaults() error {
	if o.Concurrency == 0 {
		o.Concurrency = 1
	}
	if o.Lease == 0 {
		o.Lease = 30 * time.Second
	}
	if o.Timeout == 0 {
		o.Timeout = 30 * time.Minute
	}
	if o.MaxPollInterval == 0 {
		o.MaxPollInterval = 500 * time.Millisecond
	}
	if o.Logger == nil {
		o.Logger = slog.Default()
	}
	if o.Concurrency < 1 || o.Lease < 30*time.Millisecond || o.Timeout < 0 || o.MaxPollInterval < time.Millisecond {
		return errors.New("gantry: invalid worker options (minimum lease 30ms, minimum poll interval 1ms)")
	}
	return nil
}

// Run claims one delivery per available slot and waits for handlers on cancellation.
// Once Start has granted an attempt, even an interrupted handler consumes it.
// Claim errors stop Run. A failed settlement is retried without rerunning the handler.
func (q *Queue[T]) Run(ctx context.Context, opts WorkerOptions, handler Handler[T]) error {
	if handler == nil {
		return errors.New("gantry: nil handler")
	}
	if err := opts.defaults(); err != nil {
		return err
	}
	opts.Logger = opts.Logger.With("queue", q.name)
	return worker.Run(ctx, q.store, worker.Options(opts), prepare(handler))
}

func prepare[T any](handler Handler[T]) worker.Prepare {
	return func(d *protocol.Delivery) (worker.Invoke, error) {
		job := Job[T]{ID: d.ID, Generation: d.Generation}
		if err := json.Unmarshal(d.Payload, &job.Payload); err != nil {
			return nil, fmt.Errorf("decode payload: %w", err)
		}
		return func(ctx context.Context, attempt int) error {
			job.Attempt = attempt
			return handler(ctx, job)
		}, nil
	}
}

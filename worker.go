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

// ErrShutdownTimeout means Run stopped waiting for outstanding work. Late
// handlers may still be running, but can no longer submit their results.
var ErrShutdownTimeout = worker.ErrShutdownTimeout

// ErrWorkerRunning rejects overlapping runs, including after a shutdown
// timeout while a previous handler has yet to return.
var ErrWorkerRunning = worker.ErrRunning

// Handler processes one delivery. Handlers should honor context cancellation
// and make external side effects idempotent.
type Handler[T any] func(context.Context, Job[T]) error

// WorkerOptions configures one call to Run. Zero values select defaults.
type WorkerOptions struct {
	Concurrency     int           // Maximum active handlers, default 1.
	ClaimBatchSize  int           // Maximum jobs per Redis claim, 1..32. Default 4, capped by free slots.
	LeaseDuration   time.Duration // Renewed every third of the lease, default 30 seconds.
	MaxPollInterval time.Duration // Maximum idle wait, default 500 ms.
	DrainTimeout    time.Duration // Grace before canceling handlers. Default 20 seconds.
	ShutdownTimeout time.Duration // Total shutdown budget, including drain. Default 30 seconds.
	DeadRetention   time.Duration // Optional age for automatic dead job removal. Zero disables age-based removal.
	MaxDeadJobs     int           // Optional count target. Excess dead jobs are permanently removed oldest first.
	Logger          *slog.Logger  // Defaults to slog.Default().
}

func (o *WorkerOptions) defaults() error {
	if o.Concurrency == 0 {
		o.Concurrency = 1
	}
	if o.ClaimBatchSize == 0 {
		o.ClaimBatchSize = 4
	}
	if o.ClaimBatchSize < 1 || o.ClaimBatchSize > protocol.MaxClaimBatch {
		return errors.New("gantry: claim batch size must be between 1 and 32")
	}
	if o.LeaseDuration == 0 {
		o.LeaseDuration = 30 * time.Second
	}
	if o.MaxPollInterval == 0 {
		o.MaxPollInterval = 500 * time.Millisecond
	}
	if o.ShutdownTimeout == 0 {
		o.ShutdownTimeout = 30 * time.Second
	}
	if o.DrainTimeout == 0 {
		o.DrainTimeout = o.ShutdownTimeout / 3 * 2
	}
	if o.DrainTimeout <= 0 || o.DrainTimeout >= o.ShutdownTimeout {
		return errors.New("gantry: drain must be positive and shorter than shutdown")
	}
	if o.DeadRetention < 0 || o.MaxDeadJobs < 0 || o.MaxDeadJobs > 1<<31-1 {
		return errors.New("gantry: invalid dead retention")
	}
	if o.Logger == nil {
		o.Logger = slog.Default()
	}
	if o.Concurrency < 1 || o.LeaseDuration < 30*time.Millisecond || o.MaxPollInterval < time.Millisecond {
		return errors.New("gantry: invalid worker options (minimum lease 30ms, minimum poll interval 1ms)")
	}
	return nil
}

// Registration binds one typed handler to its task.
type Registration struct {
	name    string
	prepare worker.Prepare
	err     error
}

// Handle wraps the typed handler. Decoding happens before Start.
func (t Task[T]) Handle(handler Handler[T]) Registration {
	r := Registration{name: t.name, err: t.validate()}
	if handler == nil {
		r.err = errors.New("gantry: nil handler")
		return r
	}
	r.prepare = func(d *protocol.Delivery) (worker.Invoke, error) {
		job := Job[T]{
			ID: d.ID, Task: d.Task, Queue: d.Queue, Generation: d.Generation,
			MaxAttempts: d.MaxAttempts, Timeout: d.Timeout, CreatedAt: d.CreatedAt,
		}
		if err := json.Unmarshal(d.Payload, &job.Payload); err != nil {
			return nil, fmt.Errorf("decode payload: %w", err)
		}
		return func(ctx context.Context, attempt int) error {
			job.Attempt = attempt
			return handler(ctx, job)
		}, nil
	}
	return r
}

// Worker serves one queue with a shared concurrency limit and immutable handlers.
type Worker struct {
	queue    *Queue
	opts     worker.Options
	handlers map[string]worker.Prepare
}

// NewWorker binds a single queue. Passing a Client consumes its default
// queue only, independent of producer routes.
func NewWorker(dest Destination, opts WorkerOptions, regs ...Registration) (*Worker, error) {
	q, err := resolve(dest, "")
	if err != nil {
		return nil, err
	}
	if err := opts.defaults(); err != nil {
		return nil, err
	}
	if len(regs) == 0 {
		return nil, errors.New("gantry: worker requires at least one handler")
	}
	handlers := make(map[string]worker.Prepare, len(regs))
	for _, r := range regs {
		if r.err != nil {
			return nil, r.err
		}
		if r.prepare == nil {
			return nil, errors.New("gantry: empty registration")
		}
		if _, ok := handlers[r.name]; ok {
			return nil, fmt.Errorf("gantry: duplicate handler for %q", r.name)
		}
		handlers[r.name] = r.prepare
	}
	return &Worker{queue: q, handlers: handlers, opts: worker.Options{
		Runtime:      &worker.Runtime{},
		DrainTimeout: opts.DrainTimeout, ShutdownTimeout: opts.ShutdownTimeout,
		DeadRetention: protocol.DeadRetention{MaxAge: opts.DeadRetention, MaxJobs: opts.MaxDeadJobs},
		Concurrency:   opts.Concurrency, ClaimBatchSize: opts.ClaimBatchSize, Lease: opts.LeaseDuration, MaxPollInterval: opts.MaxPollInterval,
		Logger: opts.Logger.With("queue", q.name),
	}}, nil
}

func (w *Worker) prepare(d *protocol.Delivery) (worker.Invoke, error) {
	prepare, ok := w.handlers[d.Task]
	if !ok {
		return nil, worker.ErrUnknownTask
	}
	return prepare(d)
}

// WorkerStats is a process-local snapshot. Counters accumulate across Run calls.
// InFlight counts outstanding deliveries, including preparation and settlement.
type WorkerStats struct {
	Running            bool
	Reserved           int64 // Occupied slots, including pending or uncertain claims.
	InFlight           int64
	Settling           int64
	HandlerTime        time.Duration // Cumulative invocation time.
	SettlementTime     time.Duration // Cumulative submission and lookup time.
	SubmissionAttempts uint64
	Confirmed          uint64 // Deliveries with confirmed settlement, including receipt hits.
	ReceiptHits        uint64
	Executing          int64
	Claims             uint64
	EmptyPolls         uint64
	Renewals           uint64
	LeaseLosses        uint64
	Canceled           uint64 // Leased deliveries confirmed canceled before Start.
	StorageRetries     uint64
	HandlerTimeouts    uint64
	Unconfirmed        uint64
	DeadRemoved        uint64
	DroppedLogs        uint64
}

// Stats does not contact Redis. Individual counters are sampled independently.
func (w *Worker) Stats() WorkerStats {
	if w == nil || w.opts.Runtime == nil {
		return WorkerStats{}
	}
	return WorkerStats(w.opts.Runtime.Snapshot())
}

// Run stops claiming on cancellation, drains active handlers, then cancels
// them and allows bounded settlement. It never closes the borrowed Redis client.
func (w *Worker) Run(ctx context.Context) error {
	if w == nil || w.queue == nil {
		return errors.New("gantry: uninitialized worker")
	}
	return worker.Run(ctx, w.queue.store, w.opts, w.prepare)
}

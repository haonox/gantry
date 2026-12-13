package gantry

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/haonox/gantry/internal/protocol"
)

// Task is an immutable definition, safe to declare at package scope.
// Use a new stable name for incompatible payload changes.
type Task[T any] struct {
	name     string
	defaults TaskOptions
}

// TaskOptions supplies producer-side defaults, frozen at enqueue time.
type TaskOptions struct {
	MaxAttempts int           // Includes the first execution. Zero means five.
	Timeout     time.Duration // Per attempt. Zero means 30 minutes.
}

// Define declares a task without registering it or accessing Redis.
func Define[T any](name string) Task[T] { return DefineWith[T](name, TaskOptions{}) }

// DefineWith declares a task with execution defaults. Invalid definitions
// are rejected on enqueue or worker construction.
func DefineWith[T any](name string, opts TaskOptions) Task[T] {
	if opts.MaxAttempts == 0 {
		opts.MaxAttempts = 5
	}
	if opts.Timeout == 0 {
		opts.Timeout = 30 * time.Minute
	}
	return Task[T]{name: name, defaults: opts}
}

func (t Task[T]) validate() error {
	if !validName(t.name) || t.defaults.MaxAttempts < 1 || t.defaults.MaxAttempts > 1<<31-1 || t.defaults.Timeout <= 0 {
		return errors.New("gantry: invalid task name or defaults")
	}
	return nil
}

// Name returns the stable wire name.
func (t Task[T]) Name() string { return t.name }

// RouteTo creates an exact producer route without modifying the task.
func (t Task[T]) RouteTo(queue string) Route { return Route{Task: t.name, Queue: queue} }

// Job describes an authorized execution. ID survives retries and replay.
type Job[T any] struct {
	ID          string
	Task        string
	Queue       string
	Payload     T
	Generation  int64
	Attempt     int
	MaxAttempts int
	Timeout     time.Duration
	CreatedAt   time.Time
}

// EnqueueOptions overrides the task's execution policy for one job.
// A zero MaxAttempts or Timeout inherits the corresponding task default.
type EnqueueOptions struct {
	Delay               time.Duration
	MaxAttempts         int
	Timeout             time.Duration
	IdempotencyKey      string        // Optional business key scoped to namespace, queue and task.
	DeduplicationWindow time.Duration // After completion or death. Defaults to 24h with a key.
}

// Enqueue submits a job immediately, using the task's defaults.
func (t Task[T]) Enqueue(ctx context.Context, dest Destination, payload T) (string, error) {
	return t.EnqueueWith(ctx, dest, payload, EnqueueOptions{})
}

// EnqueueWith returns the original ID for an equivalent idempotent request.
// On ErrOutcomeUnknown the returned candidate ID does not prove acceptance.
// Retry with the same key, destination, payload and effective options.
func (t Task[T]) EnqueueWith(ctx context.Context, dest Destination, payload T, o EnqueueOptions) (string, error) {
	if err := t.validate(); err != nil {
		return "", err
	}
	q, err := resolve(dest, t.name)
	if err != nil {
		return "", err
	}
	if o.MaxAttempts == 0 {
		o.MaxAttempts = t.defaults.MaxAttempts
	}
	if o.Timeout == 0 {
		o.Timeout = t.defaults.Timeout
	}
	if o.Delay < 0 || o.Timeout < 0 || o.MaxAttempts < 1 || o.MaxAttempts > 1<<31-1 || o.DeduplicationWindow < 0 {
		return "", errors.New("gantry: invalid execution policy")
	}
	if o.IdempotencyKey == "" {
		if o.DeduplicationWindow != 0 {
			return "", errors.New("gantry: deduplication window requires an idempotency key")
		}
	} else {
		if strings.TrimSpace(o.IdempotencyKey) == "" {
			return "", errors.New("gantry: empty idempotency key")
		}
		if o.DeduplicationWindow == 0 {
			o.DeduplicationWindow = 24 * time.Hour
		}
	}
	data, err := json.Marshal(payload)
	if err != nil {
		return "", fmt.Errorf("gantry: encode %q: %w", t.name, err)
	}
	return q.store.Enqueue(ctx, protocol.Message{
		ID: rand.Text(), Task: t.name, Payload: data, MaxAttempts: o.MaxAttempts, Timeout: o.Timeout, Delay: o.Delay,
		IdempotencyKey: o.IdempotencyKey, DeduplicationWindow: o.DeduplicationWindow,
	})
}

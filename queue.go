// Package gantry runs typed background jobs on Redis. All producers and
// consumers of a named queue must agree on the JSON representation of T.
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
	"github.com/haonox/gantry/internal/redisstore"
	"github.com/redis/go-redis/v9"
)

// Queue is safe for concurrent use. Its Redis connection belongs to the caller.
type Queue[T any] struct {
	name  string
	store *redisstore.Store
}

// New binds a queue to a Redis client without connecting to Redis.
// Braces are reserved for Redis Cluster hash tags.
func New[T any](client redis.Scripter, name string) (*Queue[T], error) {
	if client == nil {
		return nil, errors.New("gantry: nil Redis client")
	}
	if name == "" || strings.TrimSpace(name) != name || strings.ContainsAny(name, "{}") {
		return nil, errors.New("gantry: expected a nonempty queue name without braces or surrounding whitespace")
	}
	return &Queue[T]{name: name, store: redisstore.New(client, "default", name)}, nil
}

// Job identifies a delivery. ID stays the same across retries and replays.
type Job[T any] struct {
	ID         string
	Attempt    int // Starts at 1. Replay resets the counter.
	Payload    T
	Generation int64 // Starts at 1. Replay opens the next generation.
}

// EnqueueOptions are persisted with a job, independently of worker settings.
type EnqueueOptions struct {
	Delay       time.Duration // Minimum wait before the first attempt.
	MaxAttempts int           // Includes the first Start grant. Zero means 5.
}

// Enqueue schedules a job for immediate processing using default options.
func (q *Queue[T]) Enqueue(ctx context.Context, payload T) (string, error) {
	return q.EnqueueWith(ctx, payload, EnqueueOptions{})
}

// EnqueueWith returns the job ID and any error from Redis. On transport
// errors the job may already have been accepted, so the ID is still returned.
func (q *Queue[T]) EnqueueWith(ctx context.Context, payload T, opts EnqueueOptions) (string, error) {
	if opts.Delay < 0 || opts.MaxAttempts < 0 || opts.MaxAttempts > 1<<31-1 {
		return "", errors.New("gantry: invalid delay or attempt limit")
	}
	if opts.MaxAttempts == 0 {
		opts.MaxAttempts = 5
	}
	data, err := json.Marshal(payload)
	if err != nil {
		return "", fmt.Errorf("gantry: encode job: %w", err)
	}
	id := rand.Text()
	return id, q.store.Enqueue(ctx, protocol.Message{ID: id, Payload: data, Delay: opts.Delay, MaxAttempts: opts.MaxAttempts})
}

// DeadJob holds a failed delivery. Payload is raw JSON so a schema change
// cannot prevent inspection of older jobs.
type DeadJob struct {
	ID         string
	Payload    json.RawMessage
	Generation int64
	Attempts   int
	Deliveries int64
	Recoveries int
	Error      string
	FailedAt   time.Time
}

// Dead returns up to limit dead jobs, newest first. Limit must be 1 through 100.
func (q *Queue[T]) Dead(ctx context.Context, limit int) ([]DeadJob, error) {
	if limit < 1 || limit > 100 {
		return nil, errors.New("gantry: dead job limit must be between 1 and 100")
	}
	rows, err := q.store.Dead(ctx, limit)
	jobs := make([]DeadJob, len(rows))
	for i := range rows {
		jobs[i] = DeadJob(rows[i])
	}
	return jobs, err
}

// ErrOutcomeUnknown indicates that the server may have applied a write.
var ErrOutcomeUnknown = protocol.ErrUnknown

// ErrConflict indicates a stale generation or an incompatible operation.
var ErrConflict = protocol.ErrConflict

// Replay starts a new generation with the same ID and a fresh attempt budget.
// Pass the generation observed in Dead. Omitting it targets generation 1 only.
func (q *Queue[T]) Replay(ctx context.Context, id string, expected ...int64) (bool, error) {
	gen, err := generation(expected)
	if err != nil {
		return false, err
	}
	return q.store.Replay(ctx, id, gen)
}

// Discard permanently removes the expected dead generation. The default is 1.
func (q *Queue[T]) Discard(ctx context.Context, id string, expected ...int64) (bool, error) {
	gen, err := generation(expected)
	if err != nil {
		return false, err
	}
	return q.store.Discard(ctx, id, gen)
}

func generation(expected []int64) (int64, error) {
	if len(expected) == 0 {
		return 1, nil
	}
	if len(expected) != 1 || expected[0] < 1 {
		return 0, errors.New("gantry: expected one positive generation")
	}
	return expected[0], nil
}

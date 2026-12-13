package gantry

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/haonox/gantry/internal/protocol"
	"github.com/haonox/gantry/internal/redisstore"
)

// Queue is a reusable handle to one queue. Different tasks may share it.
type Queue struct {
	name  string
	store *redisstore.Store
}

// Name returns the queue name.
func (q *Queue) Name() string { return q.name }

func (q *Queue) destination(_ string) (*Queue, error) {
	if q == nil || q.store == nil {
		return nil, errors.New("gantry: invalid queue")
	}
	return q, nil
}

// ErrIdempotencyConflict means a key is bound to a different request or job.
var ErrIdempotencyConflict = protocol.ErrIdempotencyConflict

// DeadJob holds a failed delivery. Payload is raw JSON so a schema change
// cannot prevent inspection of older jobs.
type DeadJob struct {
	ID         string
	Task       string
	Payload    json.RawMessage
	Generation int64
	Attempts   int
	Deliveries int64
	Recoveries int
	Error      string
	FailedAt   time.Time

	// Only the immediately preceding generation is retained.
	PreviousError      string
	PreviousAttempts   int
	PreviousRecoveries int
	PreviousFailedAt   time.Time
}

// Dead returns up to limit dead jobs, newest first. Limit must be 1 through 100.
func (q *Queue) Dead(ctx context.Context, limit int) ([]DeadJob, error) {
	if _, err := q.destination(""); err != nil {
		return nil, err
	}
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
// Replay returns ErrIdempotencyConflict if a different job owns the key.
// Pass the generation observed in Dead. Omitting it targets generation 1 only.
func (q *Queue) Replay(ctx context.Context, id string, expected ...int64) (bool, error) {
	if _, err := q.destination(""); err != nil {
		return false, err
	}
	gen, err := generation(expected)
	if err != nil {
		return false, err
	}
	return q.store.Replay(ctx, id, gen)
}

// Discard removes the expected dead generation without shortening its
// deduplication window. The default generation is 1.
func (q *Queue) Discard(ctx context.Context, id string, expected ...int64) (bool, error) {
	if _, err := q.destination(""); err != nil {
		return false, err
	}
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

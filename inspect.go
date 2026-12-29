package gantry

import (
	"context"
	"errors"
	"time"
)

// JobState identifies a queue phase at the time of inspection.
type JobState string

const (
	StateReady     JobState = "ready"
	StateScheduled JobState = "scheduled"
	StateRetrying  JobState = "retrying"
	StateLeased    JobState = "leased"  // Claimed, awaiting execution authorization.
	StateRunning   JobState = "running" // Authorized, awaiting settlement.
	StateDead      JobState = "dead"
)

// JobInfo is a snapshot of one job. It excludes the payload, failure text,
// idempotency key, and ownership token. Times come from the Redis server.
type JobInfo struct {
	ID          string
	Queue       string
	Task        string
	State       JobState
	Generation  int64
	Attempts    int // Execution grants in this generation.
	MaxAttempts int
	Deliveries  int64 // Claims across all generations.
	Recoveries  int   // Expired leases recovered in this generation.
	Timeout     time.Duration
	CreatedAt   time.Time
	ObservedAt  time.Time

	// Only the timestamp for the current state is set.
	ReadySince     time.Time // Ready.
	DueAt          time.Time // Scheduled or retrying.
	LeaseExpiresAt time.Time // Leased or running.
	FailedAt       time.Time // Dead.
}

// Inspect reads a job in this queue without changing it. A missing record
// returns a zero JobInfo, false, nil. Completion, cancellation, discard, and
// retention cleanup remove records. Absence cannot prove success.
func (q *Queue) Inspect(ctx context.Context, id string) (JobInfo, bool, error) {
	if _, err := q.destination(""); err != nil {
		return JobInfo{}, false, err
	}
	if id == "" {
		return JobInfo{}, false, errors.New("gantry: empty job ID")
	}
	s, found, err := q.store.Inspect(ctx, id)
	if err != nil || !found {
		return JobInfo{}, false, err
	}
	info := JobInfo{
		ID: id, Queue: q.name, Task: s.Task, State: JobState(s.State),
		Generation: s.Generation, Attempts: s.Attempts, MaxAttempts: s.MaxAttempts,
		Deliveries: s.Deliveries, Recoveries: s.Recoveries, Timeout: s.Timeout,
		CreatedAt: s.CreatedAt, ObservedAt: s.ObservedAt,
	}
	switch info.State {
	case StateReady:
		info.ReadySince = s.At
	case StateScheduled, StateRetrying:
		info.DueAt = s.At
	case StateLeased, StateRunning:
		info.LeaseExpiresAt = s.At
	case StateDead:
		info.FailedAt = s.At
	}
	return info, true, nil
}

package redisstore

import (
	"context"
	"strconv"
	"time"

	"github.com/haonox/gantry/internal/protocol"
)

func (s *Store) Dead(ctx context.Context, limit int) ([]protocol.DeadJob, error) {
	if limit < 1 || limit > 100 {
		return nil, invalid("dead limit")
	}
	rows, err := deadScript.Run(ctx, s.client, s.keys, limit).StringSlice()
	if err != nil {
		return nil, err
	}
	const width = 13
	if len(rows)%width != 0 || len(rows) > width*limit {
		return nil, invalid("dead reply")
	}
	jobs := make([]protocol.DeadJob, 0, len(rows)/width)
	for len(rows) > 0 {
		gen, e1 := strconv.ParseInt(rows[2], 10, 64)
		attempts, e2 := strconv.Atoi(rows[3])
		deliveries, e3 := strconv.ParseInt(rows[4], 10, 64)
		recoveries, e4 := strconv.Atoi(rows[5])
		failed, e5 := strconv.ParseInt(rows[7], 10, 64)
		if e1 != nil || e2 != nil || e3 != nil || e4 != nil || e5 != nil ||
			gen < 1 || attempts < 0 || deliveries < 1 || recoveries < 0 || failed <= 0 {
			return nil, invalid("dead counters")
		}
		prevAttempts, e6 := strconv.Atoi(rows[10])
		prevRecoveries, e7 := strconv.Atoi(rows[11])
		previous, e8 := strconv.ParseInt(rows[12], 10, 64)
		if rows[8] == "" || e6 != nil || e7 != nil || e8 != nil || prevAttempts < 0 || prevRecoveries < 0 || previous < 0 || (gen > 1) != (previous > 0) {
			return nil, invalid("dead history")
		}
		var prevFailedAt time.Time
		if previous > 0 {
			prevFailedAt = time.UnixMilli(previous)
		}
		jobs = append(jobs, protocol.DeadJob{
			Task: rows[8], PreviousError: rows[9], PreviousFailedAt: prevFailedAt,
			PreviousAttempts: prevAttempts, PreviousRecoveries: prevRecoveries,
			ID: rows[0], Payload: []byte(rows[1]), Generation: gen, Attempts: attempts,
			Deliveries: deliveries, Recoveries: recoveries, Error: rows[6], FailedAt: time.UnixMilli(failed),
		})
		rows = rows[width:]
	}
	return jobs, nil
}

func (s *Store) Replay(ctx context.Context, id string, generation int64) (bool, error) {
	return s.resolve(ctx, id, generation, "replay")
}

func (s *Store) Discard(ctx context.Context, id string, generation int64) (bool, error) {
	return s.resolve(ctx, id, generation, "discard")
}

func (s *Store) resolve(ctx context.Context, id string, generation int64, action string) (bool, error) {
	n, err := resolveScript.Run(ctx, s.client, s.keys, id, action, generation).Int()
	if err != nil {
		return false, writeError(action, err)
	}
	switch n {
	case -2:
		return false, protocol.ErrIdempotencyConflict
	case -1:
		return false, protocol.ErrConflict
	case 0, 1:
		return n == 1, nil
	default:
		return false, invalid("resolve reply")
	}
}

package redisstore

import (
	"context"
	"time"
)

// Stats contains only Redis-derived values sampled in one script.
type Stats struct {
	ObservedAt                                        time.Time
	Ready, Scheduled, Retrying, Leased, Running, Dead int64
	Due, ExpiredLeases                                int64
	OldestReadyAge, OldestDeadAge, DueLag             time.Duration
	NextDueAt                                         time.Time
}

func (s *Store) Stats(ctx context.Context) (Stats, error) {
	cmd := statsScript.Run(ctx, s.client, s.keys)
	if err := cmd.Err(); err != nil {
		return Stats{}, err
	}
	row, err := cmd.Int64Slice()
	if err != nil || len(row) != 12 || row[0] <= 0 {
		return Stats{}, invalid("stats reply")
	}
	for _, n := range row {
		if n < 0 {
			return Stats{}, invalid("stats negative value")
		}
	}
	ready, delayed, active, dead := row[1], row[2]+row[3], row[4]+row[5], row[6]
	if (ready > 0) != (row[9] > 0) || (delayed == 0 && row[10] != 0) || (dead == 0 && row[11] != 0) ||
		row[7] > delayed || row[8] > active || (row[7] > 0) != (delayed > 0 && row[10] <= row[0]) {
		return Stats{}, invalid("inconsistent stats")
	}
	now := time.UnixMilli(row[0])
	age := func(count, ms int64) time.Duration {
		if count == 0 {
			return 0
		}
		return max(0, now.Sub(time.UnixMilli(ms)))
	}
	stats := Stats{
		ObservedAt: now, Ready: ready, Scheduled: row[2], Retrying: row[3], Leased: row[4], Running: row[5], Dead: dead,
		Due: row[7], ExpiredLeases: row[8], OldestReadyAge: age(ready, row[9]), DueLag: age(delayed, row[10]), OldestDeadAge: age(dead, row[11]),
	}
	if delayed > 0 {
		stats.NextDueAt = time.UnixMilli(row[10])
	}
	return stats, nil
}

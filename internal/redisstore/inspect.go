package redisstore

import (
	"context"
	"strconv"
	"time"
)

// JobSnapshot contains only metadata. At is the timestamp of the state index.
type JobSnapshot struct {
	Task, State               string
	Generation, Deliveries    int64
	Attempts, MaxAttempts     int
	Recoveries                int
	Timeout                   time.Duration
	CreatedAt, ObservedAt, At time.Time
}

func (s *Store) Inspect(ctx context.Context, id string) (JobSnapshot, bool, error) {
	cmd := inspectScript.RunRO(ctx, s.client, s.keys, id)
	if err := cmd.Err(); err != nil {
		return JobSnapshot{}, false, err
	}
	raw, err := cmd.Slice()
	if err == nil && len(raw) == 1 && raw[0] == "missing" {
		return JobSnapshot{}, false, nil
	}
	var row [11]string
	if err != nil || !stringsOnly(row[:], raw) || row[1] == "" {
		return JobSnapshot{}, false, invalid("inspect reply")
	}
	var generation, budget, attempts, deliveries, recoveries, timeout, created, observed, at int64
	for i, field := range []*int64{&generation, &budget, &attempts, &deliveries, &recoveries, &timeout, &created, &observed, &at} {
		value := row[i+2]
		n, err := strconv.ParseInt(value, 10, 64)
		if err != nil || n < 0 || strconv.FormatInt(n, 10) != value {
			return JobSnapshot{}, false, invalid("inspect number")
		}
		*field = n
	}
	if generation == 0 || budget == 0 || budget > 1<<31-1 || attempts > budget ||
		attempts > deliveries || recoveries > deliveries || recoveries > recoveryLimit ||
		timeout == 0 || created == 0 || observed == 0 {
		return JobSnapshot{}, false, invalid("inspect metadata")
	}
	switch row[0] {
	case "ready":
	case "scheduled":
		if deliveries != 0 {
			return JobSnapshot{}, false, invalid("scheduled job already delivered")
		}
	case "leased", "retrying", "running", "dead":
		if deliveries == 0 || (row[0] == "running" && attempts == 0) {
			return JobSnapshot{}, false, invalid("inspect delivery counters")
		}
	default:
		return JobSnapshot{}, false, invalid("inspect state")
	}
	return JobSnapshot{
		Task: row[1], State: row[0], Generation: generation, Deliveries: deliveries,
		MaxAttempts: int(budget), Attempts: int(attempts), Recoveries: int(recoveries),
		Timeout: time.Duration(timeout), CreatedAt: time.UnixMilli(created),
		ObservedAt: time.UnixMilli(observed), At: time.UnixMilli(at),
	}, true, nil
}

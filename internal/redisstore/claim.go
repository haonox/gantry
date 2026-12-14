package redisstore

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"fmt"
	"strconv"
	"time"

	"github.com/haonox/gantry/internal/protocol"
)

func (s *Store) Claim(ctx context.Context, lease time.Duration) (*protocol.Delivery, error) {
	result, err := s.Poll(ctx, lease, protocol.DeadRetention{}, 1)
	if err != nil || len(result.Deliveries) == 0 {
		return nil, err
	}
	return result.Deliveries[0], nil
}

func (s *Store) Poll(ctx context.Context, lease time.Duration, retention protocol.DeadRetention, limit int) (protocol.Poll, error) {
	if lease <= 0 || retention.MaxAge < 0 || retention.MaxJobs < 0 || retention.MaxJobs > 1<<31-1 || limit < 1 || limit > protocol.MaxClaimBatch {
		return protocol.Poll{}, invalid("claim arguments")
	}
	args := make([]any, 4, 4+limit)
	args[0], args[1], args[2], args[3] = millis(lease), recoveryLimit, millis(retention.MaxAge), retention.MaxJobs
	for range limit {
		args = append(args, rand.Text())
	}
	// The first independently generated token also identifies the request.
	keys := s.extra(fmt.Sprintf("claim:b:%x", sha256.Sum256([]byte(args[4].(string)))))
	sent := time.Now()
	cmd := claimScript.Run(ctx, s.client, keys, args...)
	raw, err := cmd.Slice()
	if err != nil {
		return protocol.Poll{}, commandError("claim", cmd)
	}
	return s.decodePoll(raw, args[4:], sent, lease, retention)
}

// A corrupt response must never expose even a valid prefix to the worker.
func (s *Store) decodePoll(raw, tokens []any, sent time.Time, lease time.Duration, retention protocol.DeadRetention) (protocol.Poll, error) {
	var result protocol.Poll
	var header [4]string
	if len(raw) < 4 || len(raw) > 4+len(tokens) || !stringsOnly(header[:], raw[:4]) {
		return protocol.Poll{}, invalid("poll reply")
	}
	count, err := strconv.ParseInt(header[3], 10, 64)
	if err != nil || count < 0 {
		return protocol.Poll{}, invalid("dead count")
	}
	removed, err := strconv.Atoi(header[2])
	if err != nil || removed < 0 || removed > 32 || int64(removed) > count || (retention == (protocol.DeadRetention{}) && removed > 0) {
		return protocol.Poll{}, invalid("removed count")
	}
	result.DeadCount, result.Removed = count, removed
	if header[0] == "idle" {
		ms, err := strconv.ParseInt(header[1], 10, 64)
		if len(raw) != 4 || err != nil || ms < -1 || ms > int64((1<<63-1)/time.Millisecond) {
			return protocol.Poll{}, invalid("idle hint")
		}
		result.Wait = time.Duration(ms) * time.Millisecond
		if ms > 0 {
			result.Wait = max(0, result.Wait-time.Since(sent))
		}
		return result, nil
	}
	n, err := strconv.Atoi(header[1])
	if header[0] != "claimed" || err != nil || n < 1 || n != len(raw)-4 {
		return protocol.Poll{}, invalid("claim count")
	}
	until := protocol.SafeDeadline(sent, lease)
	result.Deliveries = make([]*protocol.Delivery, 0, n)
	seen := make(map[string]bool, n)
	last, bytes := 0, 0
	for _, v := range raw[4:] {
		fields, ok := v.([]any)
		var row [10]string
		if !ok || !stringsOnly(row[:], fields) {
			return protocol.Poll{}, invalid("delivery row")
		}
		slot, err := strconv.Atoi(row[9])
		bytes += len(row[1])
		if err != nil || slot <= last || slot > len(tokens) || seen[row[0]] || (n > 1 && bytes > 1<<20) {
			return protocol.Poll{}, invalid("claim batch")
		}
		last, seen[row[0]] = slot, true
		d, err := s.decodeDelivery(row, tokens[slot-1].(string), until)
		if err != nil {
			return protocol.Poll{}, err
		}
		result.Deliveries = append(result.Deliveries, d)
	}
	return result, nil
}

func stringsOnly(dst []string, fields []any) bool {
	if len(dst) != len(fields) {
		return false
	}
	for i, v := range fields {
		var ok bool
		if dst[i], ok = v.(string); !ok {
			return false
		}
	}
	return true
}

func (s *Store) decodeDelivery(row [10]string, token string, until time.Time) (*protocol.Delivery, error) {
	if row[0] == "" || row[5] == "" {
		return nil, invalid("claim reply")
	}
	gen, e1 := strconv.ParseInt(row[2], 10, 64)
	deliveries, e2 := strconv.ParseInt(row[3], 10, 64)
	recoveries, e3 := strconv.Atoi(row[4])
	timeout, e4 := strconv.ParseInt(row[6], 10, 64)
	max, e5 := strconv.Atoi(row[7])
	created, e6 := strconv.ParseInt(row[8], 10, 64)
	if e4 != nil || e5 != nil || e6 != nil || timeout <= 0 || max < 1 || max > 1<<31-1 || created <= 0 {
		return nil, invalid("claim metadata")
	}
	if e1 != nil || e2 != nil || e3 != nil || gen < 1 || deliveries < 1 || recoveries < 0 {
		return nil, invalid("claim counters")
	}
	return &protocol.Delivery{
		Credential: protocol.Credential{ID: row[0], Generation: gen, Token: token},
		Task:       row[5], Queue: s.queue, Timeout: time.Duration(timeout), MaxAttempts: max, CreatedAt: time.UnixMilli(created),
		Payload: []byte(row[1]), Deliveries: deliveries, Recoveries: recoveries,
		SafeUntil: until,
	}, nil
}

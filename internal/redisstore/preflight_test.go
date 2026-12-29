package redisstore

import (
	"errors"
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/haonox/gantry/internal/protocol"
	"github.com/redis/go-redis/v9"
)

// Redis does not undo a Lua write on a later WRONGTYPE. Compare the
// entire private database, including maintenance indexes, markers and receipts.
func snapshot(t *testing.T, c *redis.Client) map[string]string {
	t.Helper()
	ctx := t.Context()
	keys, err := c.Keys(ctx, "*").Result()
	if err != nil {
		t.Fatal(err)
	}
	cmds, err := c.Pipelined(ctx, func(p redis.Pipeliner) error {
		for _, key := range keys {
			p.Dump(ctx, key)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	out := make(map[string]string, len(keys))
	for i, cmd := range cmds {
		out[keys[i]] = cmd.(*redis.StringCmd).Val()
	}
	return out
}

func TestPreflightRejectsWrongTypeBeforeWrites(t *testing.T) {
	ctx := t.Context()
	c, s := fixture(t, 2)
	probe := func(op string, keys []string, call func() error) {
		t.Helper()
		for _, key := range keys {
			t.Run(op+"/"+strings.TrimPrefix(key, s.prefix), func(t *testing.T) {
				exists, err := c.Exists(ctx, key).Result()
				if err != nil {
					t.Fatal(err)
				}
				if exists != 0 {
					if err := c.Rename(ctx, key, "original").Err(); err != nil {
						t.Fatal(err)
					}
					defer c.Rename(ctx, "original", key)
				}
				if err := c.Set(ctx, key, "wrong type", 0).Err(); err != nil {
					t.Fatal(err)
				}
				defer c.Del(ctx, key)
				before := snapshot(t, c)
				err = call()
				if err == nil || (op != "stats" && !errors.Is(err, protocol.ErrProtocol)) {
					t.Fatalf("unexpected error: %v", err)
				}
				if !maps.Equal(before, snapshot(t, c)) {
					t.Fatal("partial write before type rejection")
				}
			})
		}
	}
	// A due cleanup would be the first mutation in both enqueue and claim.
	if err := c.ZAdd(ctx, s.prefix+"expirations", redis.Z{Member: strings.Repeat("x", 33), Score: 0}).Err(); err != nil {
		t.Fatal(err)
	}
	probe("enqueue", s.keys, func() error {
		_, err := s.Enqueue(ctx, protocol.Message{Task: "test", ID: "other", Timeout: time.Second, MaxAttempts: 1, IdempotencyKey: "key", DeduplicationWindow: time.Hour})
		return err
	})
	probe("stats", s.keys, func() error { _, err := s.Stats(ctx); return err })
	probe("claim", s.keys, func() error { _, err := s.Claim(ctx, time.Minute); return err })
	probe("cancel", s.cancelKeys("j", 1), func() error { _, err := s.Cancel(ctx, "j", 1); return err })
	d := take(t, s)
	probe("start", []string{s.prefix + "leasedIndex", s.prefix + "runningIndex"}, func() error { _, err := s.Start(ctx, d.Credential); return err })
	start(t, s, d, 1)
	probe("ack", s.receiptKeys(d.Credential), func() error {
		_, err := s.Settle(ctx, d.Credential, protocol.Settlement{Action: protocol.Ack})
		return err
	})
	if _, err := s.Settle(ctx, d.Credential, protocol.Settlement{Action: protocol.Archive}); err != nil {
		t.Fatal(err)
	}
	probe("replay", s.keys, func() error { _, err := s.Replay(ctx, d.ID, d.Generation); return err })
	if ok, err := s.Replay(ctx, d.ID, d.Generation); err != nil || !ok {
		t.Fatal(ok, err)
	}
	checkState(t, c, s, "ready", "")
}

package redisstore

import (
	"context"
	"errors"
	"maps"
	"testing"
	"time"

	"github.com/haonox/gantry/internal/protocol"
	"github.com/redis/go-redis/v9"
)

func TestInspectReadOnly(t *testing.T) {
	ctx := t.Context()
	c, s := fixture(t, 2)
	d := take(t, s)
	start(t, s, d, 1)
	expire(t, c, s)

	// This user has no write commands and cannot use regular EVAL/EVALSHA.
	if err := c.Do(ctx, "ACL", "SETUSER", "observer", "on", ">test", "~gantry:*",
		"+eval_ro", "+evalsha_ro", "+hexists", "+hget", "+hmget", "+zscore", "+time").Err(); err != nil {
		t.Fatal(err)
	}
	reader := redis.NewClient(&redis.Options{Network: "unix", Addr: c.Options().Addr,
		Username: "observer", Password: "test", MaxRetries: -1})
	defer reader.Close()
	view := New(reader, "default", "test")
	if err := c.ScriptFlush(ctx).Err(); err != nil {
		t.Fatal(err)
	}
	before := snapshot(t, c)
	for range 2 {
		info, ok, err := view.Inspect(ctx, d.ID)
		if err != nil || !ok || info.State != "running" || info.At.UnixMilli() != 0 || info.Recoveries != 0 {
			t.Fatal(info, ok, err)
		}
		if info, ok, err := view.Inspect(ctx, "missing"); err != nil || ok || info != (JobSnapshot{}) {
			t.Fatal(info, ok, err)
		}
	}
	if !maps.Equal(before, snapshot(t, c)) {
		t.Fatal("inspection mutated Redis")
	}
	recovered := take(t, s)
	info, ok, err := view.Inspect(ctx, d.ID)
	if err != nil || !ok || info.State != "leased" || info.Recoveries != 1 || info.Deliveries != 2 || info.Attempts != 1 {
		t.Fatal(info, ok, err)
	}
	if _, err := s.Settle(ctx, recovered.Credential, protocol.Settlement{Action: protocol.Archive}); err != nil {
		t.Fatal(err)
	}
	if ok, err := s.Discard(ctx, d.ID, 1); err != nil || !ok {
		t.Fatal(ok, err)
	}
	if _, ok, err := view.Inspect(ctx, d.ID); err != nil || ok {
		t.Fatal(ok, err)
	}
}

func TestInspectDamagedIndexes(t *testing.T) {
	for _, suffix := range []string{"bodies", "phases", "readySince", "generations", "metadata"} {
		t.Run(suffix, func(t *testing.T) {
			c, s := fixture(t, 1)
			if err := c.Del(t.Context(), s.prefix+suffix).Err(); err != nil {
				t.Fatal(err)
			}
			before := snapshot(t, c)
			if info, ok, err := s.Inspect(t.Context(), "j"); err == nil || ok || info != (JobSnapshot{}) {
				t.Fatalf("returned misleading snapshot: %+v %v %v", info, ok, err)
			}
			if !maps.Equal(before, snapshot(t, c)) {
				t.Fatal("inspection modified damaged data")
			}
		})
	}
}

func (m malformedReply) EvalShaRO(context.Context, string, []string, ...any) *redis.Cmd {
	return redis.NewCmdResult(m.value, nil)
}

func TestInspectMalformedReply(t *testing.T) {
	row := []any{"running", "test", "1", "2", "1", "1", "0", "100", "100", "101", "120"}
	check := func(reply any) {
		t.Helper()
		s := New(malformedReply{value: reply}, "default", "test")
		if _, ok, err := s.Inspect(t.Context(), "j"); ok || !errors.Is(err, protocol.ErrProtocol) {
			t.Fatalf("accepted invalid reply %v: %v", reply, err)
		}
	}
	check([]any{})
	check([]any{"unknown"})
	check(row[:10])
	check(1)
	for i, value := range []any{"completed", "", "0", "0", "3", "0", "-1", "9223372036854775808", "0", "0", nil} {
		bad := append([]any(nil), row...)
		bad[i] = value
		check(bad)
	}
}

func TestInspectAfterRetentionCleanup(t *testing.T) {
	ctx := t.Context()
	c, s := fixture(t, 1)
	d := take(t, s)
	if _, err := s.Settle(ctx, d.Credential, protocol.Settlement{Action: protocol.Archive}); err != nil {
		t.Fatal(err)
	}
	if err := c.ZAddXX(ctx, s.prefix+"dead", redis.Z{Member: d.ID, Score: 1}).Err(); err != nil {
		t.Fatal(err)
	}
	if p, err := s.Poll(ctx, time.Minute, protocol.DeadRetention{MaxAge: time.Hour}, 1); err != nil || p.Removed != 1 {
		t.Fatal(p, err)
	}
	if _, ok, err := s.Inspect(ctx, d.ID); err != nil || ok {
		t.Fatal(ok, err)
	}
}

package redisstore

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/haonox/gantry/internal/protocol"
	"github.com/haonox/gantry/internal/testutil"
	"github.com/redis/go-redis/v9"
)

func TestMixedRenewal(t *testing.T) {
	ctx := t.Context()
	c, s := fixture(t, 2)
	a := take(t, s)
	if _, err := s.Enqueue(ctx, protocol.Message{Task: "test", ID: "b", Timeout: time.Minute, MaxAttempts: 1}); err != nil {
		t.Fatal(err)
	}
	b := take(t, s)
	start(t, s, b, 1)
	expire(t, c, s)
	wrong := b.Credential
	wrong.Token = "wrong"
	stale := b.Credential
	stale.Generation++
	batch := []protocol.Credential{wrong, a.Credential, b.Credential, stale}
	ok, err := s.RenewBatch(ctx, batch, time.Hour)
	if err != nil || !slices.Equal(ok, []bool{false, false, true, false}) {
		t.Fatal(ok, err)
	}
	expiry := c.ZScore(ctx, s.prefix+"leases", "b").Val()
	if expiry < float64(c.Time(ctx).Val().Add(50*time.Minute).UnixMilli()) || c.ZScore(ctx, s.prefix+"leases", "j").Val() != 0 {
		t.Fatal("wrong deadline")
	}
	if err = s.Renew(ctx, b.Credential, time.Second); err != nil || c.ZScore(ctx, s.prefix+"leases", "b").Val() != expiry {
		t.Fatal("shortened lease", err)
	}
	for _, size := range []int{0, protocol.MaxRenewBatch + 1} {
		if _, err = s.RenewBatch(ctx, make([]protocol.Credential, size), time.Hour); !errors.Is(err, protocol.ErrProtocol) {
			t.Fatal(err)
		}
	}
}

func TestPollHintsAndRetention(t *testing.T) {
	ctx, c := t.Context(), testutil.Redis(t)
	s := New(c, "default", "jobs")
	poll := func(retain time.Duration) protocol.Poll {
		t.Helper()
		p, err := s.Poll(ctx, time.Minute, protocol.DeadRetention{MaxAge: retain}, 1)
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	if p := poll(0); p.Wait >= 0 || len(p.Deliveries) != 0 {
		t.Fatal(p)
	}
	m := protocol.Message{ID: "later", Task: "test", Timeout: time.Minute, MaxAttempts: 1, Delay: time.Hour}
	if _, err := s.Enqueue(ctx, m); err != nil {
		t.Fatal(err)
	}
	if p := poll(0); p.Wait < 59*time.Minute || p.Wait > time.Hour {
		t.Fatal(p)
	}
	for i := range 34 {
		m.ID = fmt.Sprint(i)
		m.Delay = 0
		m.IdempotencyKey = m.ID
		m.DeduplicationWindow = time.Hour
		if _, err := s.Enqueue(ctx, m); err != nil {
			t.Fatal(err)
		}
		d := take(t, s)
		if p := poll(0); p.Wait < 50*time.Second || p.Wait > time.Minute {
			t.Fatal(p)
		}
		if _, err := s.Settle(ctx, d.Credential, protocol.Settlement{Action: protocol.Archive, Reason: "bad"}); err != nil {
			t.Fatal(err)
		}
		if err := c.ZAddXX(ctx, s.prefix+"dead", redis.Z{Score: 1, Member: d.ID}).Err(); err != nil {
			t.Fatal(err)
		}
	}
	if p := poll(0); p.Removed != 0 || c.ZCard(ctx, s.prefix+"dead").Val() != 34 {
		t.Fatal(p)
	}
	if p := poll(time.Minute); p.Removed != 32 || p.Wait != 0 {
		t.Fatal(p)
	}
	rows, err := s.Dead(ctx, 2)
	if err != nil || len(rows) != 2 {
		t.Fatal(rows, err)
	}
	if ok, err := s.Replay(ctx, rows[0].ID, 1); !ok || err != nil {
		t.Fatal(ok, err)
	}
	p := poll(time.Minute)
	if p.Removed != 1 || len(p.Deliveries) != 1 || p.Deliveries[0].ID != rows[0].ID || p.Deliveries[0].Generation != 2 {
		t.Fatal(p)
	}
	m.ID = "another"
	m.IdempotencyKey = rows[1].ID
	if id, err := s.Enqueue(ctx, m); err != nil || id != rows[1].ID {
		t.Fatal("binding lost", id, err)
	}
}

type malformedReply struct {
	redis.Scripter
	value any
}

func (m malformedReply) EvalSha(context.Context, string, []string, ...any) *redis.Cmd {
	return redis.NewCmdResult(m.value, nil)
}

func TestMalformedRuntimeReply(t *testing.T) {
	for _, reply := range []any{true, []any{"invalid"}, []any{int64(2)}, []any{"idle", "bogus", "0", "0"}, []any{nil}} {
		s := New(malformedReply{value: reply}, "default", "test")
		if _, err := s.Poll(t.Context(), time.Minute, protocol.DeadRetention{}, 1); !errors.Is(err, protocol.ErrProtocol) || errors.Is(err, protocol.ErrUnavailable) {
			t.Fatal(reply, err)
		}
		if _, err := s.RenewBatch(t.Context(), []protocol.Credential{{ID: "1"}}, time.Minute); !errors.Is(err, protocol.ErrProtocol) || errors.Is(err, protocol.ErrUnavailable) {
			t.Fatal(reply, err)
		}
	}
}

func TestCombinedDeadLimits(t *testing.T) {
	ctx, c := t.Context(), testutil.Redis(t)
	s := New(c, "default", "cleanup")
	for i := range 40 {
		id := fmt.Sprint(i)
		if _, err := s.Enqueue(ctx, protocol.Message{ID: id, Task: "test", Payload: []byte("0"), MaxAttempts: 1, Timeout: time.Minute}); err != nil {
			t.Fatal(err)
		}
		d := take(t, s)
		if _, err := s.Settle(ctx, d.Credential, protocol.Settlement{Action: protocol.Archive}); err != nil {
			t.Fatal(err)
		}
		// Twenty have already aged out. The size target removes 35 in total.
		if i < 20 {
			if err := c.ZAddXX(ctx, s.prefix+"dead", redis.Z{Member: id, Score: float64(i + 1)}).Err(); err != nil {
				t.Fatal(err)
			}
		}
	}
	retention := protocol.DeadRetention{MaxAge: time.Hour, MaxJobs: 5}
	first, err := s.Poll(ctx, time.Minute, retention, 1)
	if err != nil || first.DeadCount != 40 || first.Removed != 32 || first.Wait != 0 {
		t.Fatal(first, err)
	}
	second, err := s.Poll(ctx, time.Minute, retention, 1)
	if err != nil || second.DeadCount != 8 || second.Removed != 3 || second.Wait <= 0 {
		t.Fatal(second, err)
	}
	if st, err := s.Stats(ctx); err != nil || st.Dead != 5 || st.OldestDeadAge > time.Minute {
		t.Fatal(st, err)
	}
}

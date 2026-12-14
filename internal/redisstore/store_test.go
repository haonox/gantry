package redisstore

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/haonox/gantry/internal/protocol"
	"github.com/haonox/gantry/internal/testutil"
	"github.com/redis/go-redis/v9"
)

func fixture(t *testing.T, max int) (*redis.Client, *Store) {
	t.Helper()
	c := testutil.Redis(t)
	s := New(c, "default", "test")
	if _, err := s.Enqueue(t.Context(), protocol.Message{Task: "test", Timeout: time.Second, ID: "j", Payload: []byte("42"), MaxAttempts: max}); err != nil {
		t.Fatal(err)
	}
	return c, s
}

func take(t *testing.T, s *Store) *protocol.Delivery {
	t.Helper()
	d, err := s.Claim(t.Context(), time.Minute)
	if err != nil || d == nil {
		t.Fatal(d, err)
	}
	return d
}

func expire(t *testing.T, c *redis.Client, s *Store) {
	t.Helper()
	if err := c.ZAddXX(t.Context(), s.prefix+"leases", redis.Z{Member: "j", Score: 0}).Err(); err != nil {
		t.Fatal(err)
	}
}

// One and only one primary index, with matching phase and owner.
func checkState(t *testing.T, c *redis.Client, s *Store, phase, token string) {
	t.Helper()
	ctx := t.Context()
	count := 0
	for _, id := range c.LRange(ctx, s.prefix+"ready", 0, -1).Val() {
		if id == "j" {
			count++
			if phase != "ready" {
				t.Fatal("unexpected ready member", phase)
			}
		}
	}
	for _, key := range []string{"delayed", "leases", "dead"} {
		if _, err := c.ZScore(ctx, s.prefix+key, "j").Result(); err == nil {
			count++
			if key != map[string]string{"scheduled": "delayed", "retrying": "delayed", "leased": "leases", "running": "leases", "dead": "dead"}[phase] {
				t.Fatal("unexpected", key, phase)
			}
		} else if !errors.Is(err, redis.Nil) {
			t.Fatal(err)
		}
	}
	want := 1
	if phase == "" {
		want = 0
	}
	if count != want || c.HGet(ctx, s.prefix+"phases", "j").Val() != phase || c.HGet(ctx, s.prefix+"owners", "j").Val() != token {
		t.Fatalf("index count=%d, want phase=%q, owner=%q", count, phase, token)
	}
}

func start(t *testing.T, s *Store, d *protocol.Delivery, n int) {
	t.Helper()
	if got, err := s.Start(t.Context(), d.Credential); err != nil || got != n {
		t.Fatalf("Start = %d, %v, want %d", got, err, n)
	}
}

func TestLifecycle(t *testing.T) {
	ctx := t.Context()
	c, s := fixture(t, 2)
	checkState(t, c, s, "ready", "")
	d := take(t, s)
	checkState(t, c, s, "leased", d.Token)
	ack := protocol.Settlement{Action: protocol.Ack}
	if _, err := s.Settle(ctx, d.Credential, ack); !errors.Is(err, protocol.ErrConflict) {
		t.Fatal(err)
	}
	start(t, s, d, 1)
	start(t, s, d, 1)
	checkState(t, c, s, "running", d.Token)
	if _, err := s.Settle(ctx, d.Credential, protocol.Settlement{Action: protocol.Release}); !errors.Is(err, protocol.ErrConflict) {
		t.Fatal(err)
	}
	first, err := s.Settle(ctx, d.Credential, ack)
	if err != nil || first.Duplicate || first.State != "completed" {
		t.Fatal(first, err)
	}
	checkState(t, c, s, "", "")
	again, err := s.Settle(ctx, d.Credential, ack)
	if err != nil || !again.Duplicate || again.State != "completed" {
		t.Fatal(again, err)
	}
	if _, err = s.Settle(ctx, d.Credential, protocol.Settlement{Action: protocol.Archive}); !errors.Is(err, protocol.ErrConflict) {
		t.Fatal(err)
	}
}

func TestRecoveryBeforeAndAfterStart(t *testing.T) {
	ctx := t.Context()
	c, s := fixture(t, 1)
	old := take(t, s)
	expire(t, c, s)
	if _, err := s.Start(ctx, old.Credential); !errors.Is(err, protocol.ErrLeaseLost) {
		t.Fatal(err)
	}
	if err := s.Renew(ctx, old.Credential, time.Second); !errors.Is(err, protocol.ErrLeaseLost) {
		t.Fatal(err)
	}
	d := take(t, s)
	if d.Token == old.Token || d.Deliveries != 2 || d.Recoveries != 1 || d.Generation != 1 {
		t.Fatal(d)
	}
	start(t, s, d, 1)
	for _, stale := range []protocol.Credential{old.Credential, {ID: d.ID, Token: d.Token, Generation: 2}} {
		if _, err := s.Start(ctx, stale); !errors.Is(err, protocol.ErrLeaseLost) {
			t.Fatal(err)
		}
		if err := s.Renew(ctx, stale, time.Hour); !errors.Is(err, protocol.ErrLeaseLost) {
			t.Fatal(err)
		}
		for _, op := range []protocol.Action{protocol.Release, protocol.Retry, protocol.Ack, protocol.Archive} {
			if _, err := s.Settle(ctx, stale, protocol.Settlement{Action: op}); !errors.Is(err, protocol.ErrLeaseLost) {
				t.Fatal(op, err)
			}
		}
	}
	checkState(t, c, s, "running", d.Token)
	expire(t, c, s)
	if d, err := s.Claim(ctx, time.Minute); err != nil || d != nil {
		t.Fatal(d, err)
	}
	checkState(t, c, s, "dead", "")
	jobs, err := s.Dead(ctx, 1)
	if err != nil || len(jobs) != 1 || jobs[0].Attempts != 1 || jobs[0].Recoveries != 2 {
		t.Fatal(jobs, err)
	}
}

func TestVersionAndNamespaceIsolation(t *testing.T) {
	c := testutil.Redis(t)
	ctx := t.Context()
	for _, old := range []string{"gantry:v1:{test}:ready", "gantry:v2:{ZGVmYXVsdA:dGVzdA}:ready", "gantry:v3:{ZGVmYXVsdA:dGVzdA}:ready"} {
		if err := c.RPush(ctx, old, "j").Err(); err != nil {
			t.Fatal(err)
		}
		s := New(c, "default", "test")
		if d, err := s.Claim(ctx, time.Minute); d != nil || err != nil {
			t.Fatal(d, err)
		}
		if got := c.LIndex(ctx, old, 0).Val(); got != "j" {
			t.Fatal(got)
		}
	}
	first := New(c, "a:b", "c")
	second := New(c, "a", "b:c")
	for _, q := range []*Store{first, second} {
		if _, err := q.Enqueue(ctx, protocol.Message{Task: "test", Timeout: time.Second, ID: "j", Payload: []byte("42"), Delay: time.Hour, MaxAttempts: 1}); err != nil {
			t.Fatal(err)
		}
		checkState(t, c, q, "scheduled", "")
	}
	if err := c.ZAddXX(ctx, first.prefix+"delayed", redis.Z{Member: "j", Score: 0}).Err(); err != nil {
		t.Fatal(err)
	}
	d := take(t, first)
	checkState(t, c, first, "leased", d.Token)
	checkState(t, c, second, "scheduled", "")
	if _, err := second.Start(ctx, d.Credential); !errors.Is(err, protocol.ErrLeaseLost) {
		t.Fatal(err)
	}
}

func TestWrongTypeBeforeSettle(t *testing.T) {
	ctx := t.Context()
	c, s := fixture(t, 2)
	d := take(t, s)
	start(t, s, d, 1)
	if err := c.Set(ctx, s.prefix+"delayed", "damaged", 0).Err(); err != nil {
		t.Fatal(err)
	}
	out := protocol.Settlement{Action: protocol.Retry, Delay: time.Minute}
	if _, err := s.Settle(ctx, d.Credential, out); !errors.Is(err, protocol.ErrProtocol) {
		t.Fatal(err)
	}
	if err := c.Del(ctx, s.prefix+"delayed").Err(); err != nil {
		t.Fatal(err)
	}
	checkState(t, c, s, "running", d.Token)
	if r, err := s.Settle(ctx, d.Credential, out); err != nil || r.Duplicate {
		t.Fatal(r, err)
	}
	checkState(t, c, s, "retrying", "")
}

func TestConcurrentGrantAndSettlement(t *testing.T) {
	c, s := fixture(t, 2)
	d := take(t, s)
	ctx := t.Context()
	const n = 12
	var wg sync.WaitGroup
	var commits atomic.Int32
	for range n {
		wg.Go(func() {
			if a, err := s.Start(ctx, d.Credential); err != nil || a != 1 {
				t.Error(a, err)
			}
		})
	}
	wg.Wait()
	for range n {
		wg.Go(func() {
			r, err := s.Settle(ctx, d.Credential, protocol.Settlement{Action: protocol.Retry})
			if err != nil {
				t.Error(err)
				return
			}
			if !r.Duplicate {
				commits.Add(1)
			}
		})
	}
	wg.Wait()
	if commits.Load() != 1 {
		t.Fatalf("committed %d times", commits.Load())
	}
	checkState(t, c, s, "retrying", "")
	next := take(t, s)
	start(t, s, next, 2)
	checkState(t, c, s, "running", next.Token)
}

// A cleanup backlog must neither extend the window nor delete a newer job.
func TestBindingCleanupWithBacklog(t *testing.T) {
	c := testutil.Redis(t)
	ctx := t.Context()
	s := New(c, "default", "test")
	m := protocol.Message{ID: "old", Task: "task", Payload: []byte("42"), Timeout: time.Second, MaxAttempts: 1, IdempotencyKey: "key", DeduplicationWindow: time.Hour}
	if _, err := s.Enqueue(ctx, m); err != nil {
		t.Fatal(err)
	}
	d := take(t, s)
	start(t, s, d, 1)
	if _, err := s.Settle(ctx, d.Credential, protocol.Settlement{Action: protocol.Ack}); err != nil {
		t.Fatal(err)
	}
	scope, _ := identity(m)
	key := s.prefix + "expirations"
	due := []redis.Z{{Member: string(scope) + m.ID, Score: 1}}
	for i := range 32 {
		due = append(due, redis.Z{Member: string(make([]byte, 32)) + string(rune(i)), Score: 0})
	}
	if err := c.ZAdd(ctx, key, due...).Err(); err != nil {
		t.Fatal(err)
	}
	m.ID = "replacement"
	if id, err := s.Enqueue(ctx, m); id != m.ID || err != nil {
		t.Fatal(id, err)
	}
	if n, err := c.ZCard(ctx, key).Result(); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	next := take(t, s)
	if next.ID != m.ID || c.ZCard(ctx, key).Val() != 0 {
		t.Fatal(next)
	}
	m.ID = "another"
	if id, err := s.Enqueue(ctx, m); id != next.ID || err != nil {
		t.Fatal(id, err)
	}
}

func TestDamagedBindingDoesNotRevokeLease(t *testing.T) {
	c := testutil.Redis(t)
	ctx := t.Context()
	s := New(c, "default", "test")
	m := protocol.Message{ID: "j", Task: "task", Payload: []byte("42"), Timeout: time.Second, MaxAttempts: 1, IdempotencyKey: "key", DeduplicationWindow: time.Hour}
	if _, err := s.Enqueue(ctx, m); err != nil {
		t.Fatal(err)
	}
	d := take(t, s)
	start(t, s, d, 1)
	if err := c.Del(ctx, s.prefix+"bindings").Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Settle(ctx, d.Credential, protocol.Settlement{Action: protocol.Ack}); !errors.Is(err, protocol.ErrProtocol) {
		t.Fatal(err)
	}
	checkState(t, c, s, "running", d.Token)
	expire(t, c, s)
	if _, err := s.Claim(ctx, time.Minute); !errors.Is(err, protocol.ErrProtocol) {
		t.Fatal(err)
	}
	checkState(t, c, s, "running", d.Token)
}

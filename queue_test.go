package gantry

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/haonox/gantry/internal/protocol"
	"github.com/haonox/gantry/internal/redisstore"
	"github.com/haonox/gantry/internal/testutil"
	"github.com/haonox/gantry/internal/worker"
	"github.com/redis/go-redis/v9"
)

func testQueue[T any](t testing.TB, c *redis.Client, name string) *Queue[T] {
	t.Helper()
	q, err := New[T](c, name)
	if err != nil {
		t.Fatal(err)
	}
	return q
}

func mustClaim(t testing.TB, s *redisstore.Store, lease time.Duration) *protocol.Delivery {
	t.Helper()
	d, err := s.Claim(t.Context(), lease)
	if err != nil || d == nil {
		t.Fatalf("expected delivery, got %v, %v", d, err)
	}
	return d
}

func ack(t testing.TB, s *redisstore.Store, d *protocol.Delivery) {
	t.Helper()
	if _, err := s.Start(t.Context(), d.Credential); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Settle(t.Context(), d.Credential, protocol.Settlement{Action: protocol.Ack}); err != nil {
		t.Fatal(err)
	}
}

func expectEmpty(t testing.TB, c *redis.Client) {
	t.Helper()
	keys, err := c.Keys(t.Context(), "*").Result()
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range keys {
		if !strings.Contains(key, ":receipt:") && !strings.Contains(key, ":claim:") {
			t.Fatalf("leaked live key %s", key)
		}
		if ttl := c.PTTL(t.Context(), key).Val(); ttl <= 0 {
			t.Fatal("unbounded protocol record", key)
		}
	}
}

func TestValidation(t *testing.T) {
	ctx := t.Context()
	c := redis.NewClient(&redis.Options{})
	defer c.Close()
	for _, name := range []string{"", " ", "{a}", "a}", " a"} {
		if _, err := New[int](c, name); err == nil {
			t.Errorf("accepted %q", name)
		}
	}
	q := testQueue[any](t, c, "test")
	if _, err := q.Enqueue(ctx, make(chan int)); err == nil {
		t.Fatal("accepted non-JSON job")
	}
	for _, opts := range []EnqueueOptions{{MaxAttempts: -1}, {Delay: -1}} {
		if id, err := q.EnqueueWith(ctx, 1, opts); err == nil || id != "" {
			t.Errorf("accepted %+v", opts)
		}
	}
	for _, opts := range []WorkerOptions{{Concurrency: -1}, {Timeout: -1}, {Lease: 1}, {MaxPollInterval: -1}} {
		if err := opts.defaults(); err == nil {
			t.Errorf("accepted %+v", opts)
		}
	}
	if err := q.Run(ctx, WorkerOptions{}, nil); err == nil {
		t.Fatal("accepted nil handler")
	}
}

func TestFIFOAndDelay(t *testing.T) {
	ctx, c := t.Context(), testutil.Redis(t)
	q := testQueue[string](t, c, "mail")
	other := testQueue[string](t, c, "other")
	scheduled, err := q.EnqueueWith(ctx, "later", EnqueueOptions{Delay: 200 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	for _, body := range []string{"one", "two"} {
		if _, err := q.Enqueue(ctx, body); err != nil {
			t.Fatal(err)
		}
	}
	if d, err := other.store.Claim(ctx, time.Second); d != nil || err != nil {
		t.Fatal(d, err)
	}
	for _, body := range []string{"one", "two"} {
		d := mustClaim(t, q.store, time.Second)
		if string(d.Payload) != fmt.Sprintf("%q", body) || d.Deliveries != 1 {
			t.Fatal(d)
		}
		ack(t, q.store, d)
	}
	if d, err := q.store.Claim(ctx, time.Second); d != nil || err != nil {
		t.Fatal("early delivery", d, err)
	}
	time.Sleep(210 * time.Millisecond)
	if err := c.ScriptFlush(ctx).Err(); err != nil {
		t.Fatal(err)
	}
	d := mustClaim(t, q.store, time.Second)
	if d.ID != scheduled {
		t.Fatal(d)
	}
	ack(t, q.store, d)
	expectEmpty(t, c)
}

func TestDeadReplayDiscard(t *testing.T) {
	ctx, c := t.Context(), testutil.Redis(t)
	q := testQueue[int](t, c, "jobs")
	id, err := q.EnqueueWith(ctx, 42, EnqueueOptions{MaxAttempts: 1})
	if err != nil {
		t.Fatal(err)
	}
	old := mustClaim(t, q.store, 30*time.Millisecond)
	if _, err := q.store.Start(ctx, old.Credential); err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond)
	if d, err := q.store.Claim(ctx, time.Second); err != nil || d != nil {
		t.Fatal(d, err)
	}
	jobs, err := q.Dead(ctx, 1)
	if err != nil || len(jobs) != 1 || jobs[0].ID != id || jobs[0].Error != "lease expired" || string(jobs[0].Payload) != "42" || jobs[0].Attempts != 1 {
		t.Fatal(jobs, err)
	}
	if ok, err := q.Replay(ctx, id); err != nil || !ok {
		t.Fatal(ok, err)
	}
	if ok, err := q.Replay(ctx, id); err != nil || ok {
		t.Fatal(ok, err)
	}
	d := mustClaim(t, q.store, time.Second)
	if d.ID != id || d.Generation != 2 || d.Deliveries != 2 {
		t.Fatal(d)
	}
	if ok, err := q.Discard(ctx, id); err != nil || ok {
		t.Fatal(ok, err)
	}
	if n, err := q.store.Start(ctx, d.Credential); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	if _, err := q.store.Settle(ctx, d.Credential, protocol.Settlement{Action: protocol.Retry, Delay: time.Second, Reason: "bad"}); err != nil {
		t.Fatal(err)
	}
	if _, err := q.Replay(ctx, id, 1); !errors.Is(err, ErrConflict) {
		t.Fatal(err)
	}
	if _, err := q.Discard(ctx, id, 1); !errors.Is(err, ErrConflict) {
		t.Fatal(err)
	}
	if ok, err := q.Discard(ctx, id, 2); err != nil || !ok {
		t.Fatal(ok, err)
	}
	expectEmpty(t, c)
}

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

func TestWorkerRetry(t *testing.T) {
	c := testutil.Redis(t)
	q := testQueue[int](t, c, "jobs")
	ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()
	id, err := q.Enqueue(ctx, 7)
	if err != nil {
		t.Fatal(err)
	}
	var attempts int
	err = q.Run(ctx, WorkerOptions{Logger: quiet, MaxPollInterval: 20 * time.Millisecond}, func(ctx context.Context, j Job[int]) error {
		attempts++
		if j.ID != id || j.Payload != 7 || j.Attempt != attempts {
			t.Errorf("unexpected job %+v", j)
		}
		if attempts == 1 {
			panic("temporary failure")
		}
		stop()
		return nil
	})
	if err != nil || attempts != 2 {
		t.Fatal(attempts, err)
	}
	expectEmpty(t, c)
}

func TestPermanentFailureAndTimeout(t *testing.T) {
	c := testutil.Redis(t)
	q := testQueue[string](t, c, "jobs")
	ctx := t.Context()
	opts := WorkerOptions{Lease: time.Second, Timeout: 50 * time.Millisecond, Logger: quiet}
	for _, tc := range []struct {
		payload any
		want    string
	}{
		{"invalid", "broken"}, {"timeout", "deadline exceeded"}, {123, "decode payload"},
	} {
		producer := testQueue[any](t, c, "jobs")
		max := 5
		if tc.payload == "timeout" {
			max = 1
		}
		id, err := producer.EnqueueWith(ctx, tc.payload, EnqueueOptions{MaxAttempts: max})
		if err != nil {
			t.Fatal(err)
		}
		if err := worker.Execute(ctx, q.store, mustClaim(t, q.store, opts.Lease), worker.Options(opts), prepare(func(ctx context.Context, job Job[string]) error {
			if job.Payload == "invalid" {
				return fmt.Errorf("broken: %w", ErrNoRetry)
			}
			<-ctx.Done()
			return ctx.Err()
		})); err != nil {
			t.Fatal(err)
		}
		jobs, err := q.Dead(ctx, 1)
		if err != nil || len(jobs) != 1 || !strings.Contains(jobs[0].Error, tc.want) {
			t.Fatal(jobs, err)
		}
		if tc.payload == 123 && jobs[0].Attempts != 0 {
			t.Fatal("decode consumed attempt")
		}
		if ok, err := q.Discard(ctx, id); !ok || err != nil {
			t.Fatal(ok, err)
		}
	}
	expectEmpty(t, c)
}

func TestHeartbeatAndShutdown(t *testing.T) {
	c := testutil.Redis(t)
	q := testQueue[int](t, c, "jobs")
	ctx, stop := context.WithTimeout(t.Context(), 4*time.Second)
	defer stop()
	id, err := q.EnqueueWith(ctx, 42, EnqueueOptions{MaxAttempts: 1})
	if err != nil {
		t.Fatal(err)
	}
	err = q.Run(ctx, WorkerOptions{Lease: 180 * time.Millisecond}, func(ctx context.Context, j Job[int]) error {
		time.Sleep(420 * time.Millisecond)
		if d, err := q.store.Claim(ctx, time.Second); err != nil || d != nil {
			t.Error(d, err)
		}
		stop()
		return ctx.Err()
	})
	if err != nil {
		t.Fatal(err)
	}
	jobs, err := q.Dead(t.Context(), 1)
	if err != nil || len(jobs) != 1 || jobs[0].ID != id || jobs[0].Attempts != 1 || jobs[0].Error != "context canceled" {
		t.Fatal(jobs, err)
	}
	if ok, err := q.Discard(t.Context(), id); err != nil || !ok {
		t.Fatal(err)
	}
	expectEmpty(t, c)
}

func TestCompetingWorkers(t *testing.T) {
	c := testutil.Redis(t)
	const count = 100
	producer := testQueue[int](t, c, "jobs")
	ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()
	for i := range count {
		if _, err := producer.Enqueue(ctx, i); err != nil {
			t.Fatal(err)
		}
	}
	var seen [count]atomic.Int32
	var completed atomic.Int32
	var wg sync.WaitGroup
	for range 2 {
		client := redis.NewClient(c.Options())
		defer client.Close()
		q := testQueue[int](t, client, "jobs")
		wg.Go(func() {
			var active atomic.Int32
			err := q.Run(ctx, WorkerOptions{Concurrency: 4}, func(ctx context.Context, j Job[int]) error {
				if active.Add(1) > 4 {
					t.Error("concurrency exceeded")
				}
				defer active.Add(-1)
				if seen[j.Payload].Add(1) != 1 {
					t.Error("duplicate", j)
				}
				time.Sleep(2 * time.Millisecond)
				if completed.Add(1) == count {
					stop()
				}
				return nil
			})
			if err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if completed.Load() != count {
		t.Fatal("completed", completed.Load())
	}
	expectEmpty(t, c)
}

func TestLostLeaseCancelsHandler(t *testing.T) {
	c := testutil.Redis(t)
	q := testQueue[int](t, c, "lost")
	ctx, stop := context.WithTimeout(t.Context(), 3*time.Second)
	defer stop()
	id, err := q.Enqueue(ctx, 42)
	if err != nil {
		t.Fatal(err)
	}
	lease := 300 * time.Millisecond
	d := mustClaim(t, q.store, lease)
	opts := WorkerOptions{Lease: lease, Timeout: 2 * time.Second, Logger: quiet}
	err = worker.Execute(ctx, q.store, d, worker.Options(opts), prepare(func(handlerCtx context.Context, j Job[int]) error {
		// Force a takeover while the first handler is running.
		keys, err := c.Keys(ctx, "gantry:v2:*:leases").Result()
		if err != nil || len(keys) != 1 {
			t.Fatal(keys, err)
		}
		if err := c.ZAdd(ctx, keys[0], redis.Z{Score: 0, Member: id}).Err(); err != nil {
			t.Fatal(err)
		}
		next := mustClaim(t, q.store, time.Second)
		<-handlerCtx.Done()
		if !errors.Is(handlerCtx.Err(), context.Canceled) || ctx.Err() != nil {
			t.Error("heartbeat did not cancel handler")
		}
		ack(t, q.store, next)
		return nil
	}))
	if !errors.Is(err, protocol.ErrLeaseLost) {
		t.Fatal(err)
	}
	expectEmpty(t, c)
}

func TestClaimFailureStopsRun(t *testing.T) {
	c := testutil.Redis(t)
	q := testQueue[int](t, c, "jobs")
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	err := q.Run(t.Context(), WorkerOptions{}, func(context.Context, Job[int]) error {
		t.Error("handler should not run")
		return nil
	})
	if !errors.Is(err, redis.ErrClosed) {
		t.Fatalf("claim error: %v", err)
	}
}

// BenchmarkRoundTrip includes JSON, enqueue, claim, Start and acknowledgment over
// a local Unix socket. It excludes polling and handler execution.
func BenchmarkRoundTrip(b *testing.B) {
	c := testutil.Redis(b)
	q := testQueue[string](b, c, "jobs")
	ctx := b.Context()
	b.ReportAllocs()
	for b.Loop() {
		if _, err := q.Enqueue(ctx, "hello"); err != nil {
			b.Fatal(err)
		}
		d, err := q.store.Claim(ctx, time.Minute)
		if err != nil || d == nil {
			b.Fatal(d, err)
		}
		ack(b, q.store, d)
	}
}

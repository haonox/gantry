package gantry

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/haonox/gantry/internal/testutil"
	"github.com/redis/go-redis/v9"
)

func TestShutdownCancelsAfterDrain(t *testing.T) {
	c := testutil.Redis(t)
	q := NewClient(c).Queue("jobs")
	task := Define[int]("test")
	ctx, stop := context.WithTimeout(t.Context(), 4*time.Second)
	defer stop()
	id, err := task.EnqueueWith(ctx, q, 42, EnqueueOptions{MaxAttempts: 1})
	if err != nil {
		t.Fatal(err)
	}
	const drain = 40 * time.Millisecond
	w, err := NewWorker(q, WorkerOptions{DrainTimeout: drain, ShutdownTimeout: time.Second, Logger: quiet},
		task.Handle(func(handler context.Context, j Job[int]) error {
			started := time.Now()
			stop()
			<-handler.Done()
			if time.Since(started) < drain {
				t.Error("no drain period")
			}
			return handler.Err()
		}))
	if err != nil {
		t.Fatal(err)
	}
	if err = w.Run(ctx); err != nil {
		t.Fatal(err)
	}
	jobs, err := q.Dead(t.Context(), 1)
	if err != nil || len(jobs) != 1 || jobs[0].ID != id || jobs[0].Attempts != 1 || jobs[0].Error != "context canceled" {
		t.Fatal(jobs, err)
	}
	if stats := w.Stats(); stats.Running || stats.InFlight != 0 || stats.Claims != 1 || stats.HandlerTimeouts != 0 {
		t.Fatal(stats)
	}
}

func TestBoundedShutdownFencesLateHandler(t *testing.T) {
	c := testutil.Redis(t)
	q := NewClient(c).Queue("jobs")
	task := Define[int]("test")
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	id, err := task.Enqueue(ctx, q, 42)
	if err != nil {
		t.Fatal(err)
	}
	release := make(chan struct{})
	called := make(chan struct{})
	w, err := NewWorker(q, WorkerOptions{DrainTimeout: 20 * time.Millisecond, ShutdownTimeout: 100 * time.Millisecond, Logger: quiet},
		task.Handle(func(context.Context, Job[int]) error {
			close(called)
			<-release
			return nil
		}))
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()
	select {
	case <-called:
	case <-time.After(2 * time.Second):
		close(release)
		t.Fatal("handler did not run")
	}
	stop()
	select {
	case err = <-done:
		if !errors.Is(err, ErrShutdownTimeout) {
			close(release)
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		close(release)
		t.Fatal("Run blocked on handler")
	}
	if stats := w.Stats(); stats.Executing != 1 || stats.InFlight != 1 || !stats.Running {
		t.Error(stats)
	}
	if err = w.Run(ctx); !errors.Is(err, ErrWorkerRunning) {
		t.Error(err)
	}
	close(release)
	deadline := time.Now().Add(time.Second)
	for w.Stats().Running && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if w.Stats().Running {
		t.Fatal("handler still tracked")
	}
	// A late nil cannot be committed even while Redis still has a valid lease.
	keys, err := c.Keys(t.Context(), "*:leases").Result()
	if err != nil || len(keys) != 1 {
		t.Fatal(keys, err)
	}
	if err = c.ZAddXX(t.Context(), keys[0], redis.Z{Member: id, Score: 0}).Err(); err != nil {
		t.Fatal(err)
	}
	d := mustClaim(t, q.store, time.Minute)
	if d.ID != id || d.Recoveries != 1 {
		t.Fatal(d)
	}
	if n, err := q.store.Start(t.Context(), d.Credential); err != nil || n != 2 {
		t.Fatal(n, err)
	}
}

func TestClaimBatchOptions(t *testing.T) {
	for _, tc := range []struct{ size, want int }{{0, 4}, {1, 1}, {32, 32}} {
		opts := WorkerOptions{ClaimBatchSize: tc.size}
		if err := opts.defaults(); err != nil || opts.ClaimBatchSize != tc.want {
			t.Fatal(opts, err)
		}
	}
}

func TestInvalidWorkerOptions(t *testing.T) {
	for _, o := range []WorkerOptions{
		{ClaimBatchSize: -1}, {ClaimBatchSize: 33}, {DrainTimeout: -1}, {ShutdownTimeout: -1}, {DrainTimeout: time.Second, ShutdownTimeout: time.Second}, {DeadRetention: -1},
	} {
		if err := o.defaults(); err == nil {
			t.Fatal(o)
		}
	}
}

// Refuse the worker's first socket connection. The same Run must reconnect,
// consume the waiting job once, and leave the borrowed pool usable.
func TestWorkerReconnectsToRedis(t *testing.T) {
	c := testutil.Redis(t)
	ctx, stop := context.WithTimeout(t.Context(), 4*time.Second)
	defer stop()
	task := Define[int]("test")
	id, err := task.Enqueue(ctx, NewClient(c), 42)
	if err != nil {
		t.Fatal(err)
	}
	var available atomic.Bool
	pool := redis.NewClient(&redis.Options{
		Addr: c.Options().Addr, Network: "unix", MaxRetries: -1, DialerRetries: 1,
		Dialer: func(ctx context.Context, network, addr string) (net.Conn, error) {
			if !available.Load() {
				return nil, syscall.ECONNREFUSED
			}
			return (&net.Dialer{}).DialContext(ctx, network, addr)
		},
	})
	defer pool.Close()
	var got string
	w, err := NewWorker(NewClient(pool), WorkerOptions{LeaseDuration: 200 * time.Millisecond, Logger: quiet}, task.Handle(func(_ context.Context, j Job[int]) error {
		got = j.ID
		stop()
		return nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()
	for w.Stats().StorageRetries == 0 && ctx.Err() == nil {
		time.Sleep(time.Millisecond)
	}
	available.Store(true)
	if err = <-done; err != nil || got != id || w.Stats().Claims != 1 {
		t.Fatal(err, got, w.Stats())
	}
	if err = pool.Ping(t.Context()).Err(); err != nil {
		t.Fatal(err)
	}
	expectEmpty(t, c)
}

package gantry

import (
	"context"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/haonox/gantry/internal/testutil"
	"github.com/redis/go-redis/v9"
)

// Runs in isolation from other tests (no t.Parallel). Each wave spans at
// least two renewal batches and two renewal intervals. Sample retained heap
// only after draining and GC, with a warm pool and the same Worker.
func TestWorkerResourceBounds(t *testing.T) {
	if testing.Short() {
		t.Skip("multi-wave resource test")
	}
	const slots = 70
	waves := 6
	if raw := os.Getenv("GANTRY_STRESS_WAVES"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 2 || n > 1000 {
			t.Fatal("GANTRY_STRESS_WAVES must be between 2 and 1000")
		}
		waves = n
	}
	c := testutil.Redis(t)
	pool := redis.NewClient(&redis.Options{Network: "unix", Addr: c.Options().Addr, PoolSize: 2, MaxActiveConns: 2, MaxRetries: -1, DialerRetries: 1, PoolTimeout: time.Second})
	defer pool.Close()
	q := NewClient(c).Queue("load")
	task := Define[string]("load")
	body := strings.Repeat("a", 32<<10)
	var gate chan struct{}
	var active, peak atomic.Int64
	w, err := NewWorker(NewClient(pool).Queue(q.Name()), WorkerOptions{
		Concurrency: slots, ClaimBatchSize: 32, LeaseDuration: 600 * time.Millisecond, Logger: quiet,
		DrainTimeout: time.Second, ShutdownTimeout: 2 * time.Second,
	}, task.Handle(func(ctx context.Context, j Job[string]) error {
		n := active.Add(1)
		defer active.Add(-1)
		for old := peak.Load(); n > old; old = peak.Load() {
			if peak.CompareAndSwap(old, n) {
				break
			}
		}
		if n > slots || j.Attempt != 1 || j.Payload != body {
			t.Error("unexpected execution", n, j.Attempt)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-gate:
			return nil
		}
	}))
	if err != nil {
		t.Fatal(err)
	}
	var baseline uint64
	var idle, maxG int
	for i := range waves {
		for range slots {
			if _, err := task.Enqueue(t.Context(), q, body); err != nil {
				t.Fatal(err)
			}
		}
		gate = make(chan struct{})
		ctx, stop := context.WithTimeout(t.Context(), 8*time.Second)
		done := make(chan error, 1)
		go func() { done <- w.Run(ctx) }()
		func() {
			defer stop()
			defer close(gate)
			eventually(t, 4*time.Second, "all slots executing", func() bool {
				st := snapshot(t, q)
				if st.Ready+st.Leased+st.Running != slots {
					t.Fatalf("inconsistent concurrent snapshot %+v", st)
				}
				return active.Load() == slots
			})
			maxG = max(maxG, runtime.NumGoroutine())
			before := w.Stats().Renewals
			eventually(t, 2*time.Second, "two rounds of renewal", func() bool { return w.Stats().Renewals >= before+2*slots })
			if st := snapshot(t, q); st.Running != slots || st.ExpiredLeases != 0 {
				t.Fatal(st)
			}
		}()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if st := w.Stats(); st.Executing != 0 || st.InFlight != 0 || st.Reserved != 0 || st.Settling != 0 || st.Confirmed != st.Claims || st.Running || st.Claims != uint64((i+1)*slots) || st.LeaseLosses+st.Unconfirmed != 0 {
			t.Fatal(st)
		}
		if st := snapshot(t, q); st != (QueueStats{ObservedAt: st.ObservedAt}) {
			t.Fatal(st)
		}
		if p := pool.PoolStats(); p.TotalConns > 2 || p.Timeouts != 0 {
			t.Fatal(p)
		}
		if i > 0 {
			eventually(t, time.Second, "worker goroutines to exit", func() bool { return runtime.NumGoroutine() <= idle+8 })
		}
		runtime.GC()
		var mem runtime.MemStats
		runtime.ReadMemStats(&mem)
		if i == 0 {
			baseline = mem.HeapAlloc
			idle = runtime.NumGoroutine()
		}
		if mem.HeapAlloc > baseline+(8<<20) {
			t.Fatalf("live heap grew %d bytes after drain", mem.HeapAlloc-baseline)
		}
		if i == 0 || i == waves-1 {
			t.Logf("wave=%d live_heap=%d idle_goroutines=%d pool=%+v", i+1, mem.HeapAlloc, runtime.NumGoroutine(), pool.PoolStats())
		}
	}
	if peak.Load() != slots || maxG > idle+slots+32 {
		t.Fatal(peak.Load(), maxG, idle)
	}
	t.Logf("peak_handlers=%d sampled_goroutines=%d stats=%+v", peak.Load(), maxG, w.Stats())
}

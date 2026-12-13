package gantry

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/haonox/gantry/internal/protocol"
	"github.com/haonox/gantry/internal/testutil"
	"github.com/haonox/gantry/internal/worker"
	"github.com/redis/go-redis/v9"
)

func TestInvalidDefinitionsAndRoutes(t *testing.T) {
	c := testutil.Redis(t)
	client := NewClient(c)
	if _, err := NewClientWith((*redis.Client)(nil), ClientOptions{}); err == nil {
		t.Fatal("accepted nil Redis client")
	}
	for _, opts := range []ClientOptions{
		{Namespace: " bad"}, {DefaultQueue: " "}, {Routes: []Route{{Task: "test"}}},
		{Routes: []Route{{Queue: "mail"}}}, {Routes: []Route{{"task", "mail"}, {"task", "priority"}}},
	} {
		if _, err := NewClientWith(c, opts); err == nil {
			t.Errorf("accepted %+v", opts)
		}
	}
	h := func(context.Context, Job[int]) error { return nil }
	for _, task := range []Task[int]{{}, Define[int](" "), DefineWith[int]("test", TaskOptions{MaxAttempts: -1}), DefineWith[int]("test", TaskOptions{Timeout: -1})} {
		if _, err := task.Enqueue(t.Context(), client, 1); err == nil {
			t.Error("invalid task enqueued")
		}
		if _, err := NewWorker(client, WorkerOptions{}, task.Handle(h)); err == nil {
			t.Error("invalid task registered")
		}
	}
	task := Define[int]("test")
	r := task.Handle(h)
	for _, dest := range []Destination{nil, (*Client)(nil), (*Queue)(nil), &Queue{}, &Client{}, client.Queue("")} {
		if _, err := task.Enqueue(t.Context(), dest, 1); err == nil {
			t.Error("invalid destination accepted")
		}
		if _, err := NewWorker(dest, WorkerOptions{}, r); err == nil {
			t.Error("invalid worker destination")
		}
	}
	other := Define[string](task.Name()).Handle(func(context.Context, Job[string]) error { return nil })
	for _, regs := range [][]Registration{nil, {{}}, {r, r}, {r, other}, {task.Handle(nil)}} {
		if _, err := NewWorker(client, WorkerOptions{}, regs...); err == nil {
			t.Error("invalid registration accepted")
		}
	}
	expectEmpty(t, c)
}

// T01. Exact routes are producer-only. Multiple task types share the same worker.
func TestRoutingAndTypedDispatch(t *testing.T) {
	c := testutil.Redis(t)
	ctx, stop := context.WithTimeout(t.Context(), 3*time.Second)
	defer stop()
	type Welcome struct{ User int }
	welcome := DefineWith[Welcome]("welcome.v1", TaskOptions{MaxAttempts: 2, Timeout: time.Minute})
	invoice := Define[string]("invoice")
	routes := []Route{welcome.RouteTo("mail"), invoice.RouteTo("mail")}
	client, err := NewClientWith(c, ClientOptions{DefaultQueue: "normal", Routes: routes})
	if err != nil {
		t.Fatal(err)
	}
	routes[0].Queue = "changed"
	first, err := welcome.Enqueue(ctx, client, Welcome{42})
	if err != nil {
		t.Fatal(err)
	}
	second, err := invoice.EnqueueWith(ctx, client, "paid", EnqueueOptions{Timeout: time.Second, MaxAttempts: 1})
	if err != nil {
		t.Fatal(err)
	}
	urgent := client.Queue("urgent")
	override, err := welcome.Enqueue(ctx, urgent, Welcome{43})
	if err != nil {
		t.Fatal(err)
	}
	fallback := Define[int]("invoice.v2")
	defaultID, err := fallback.Enqueue(ctx, client, 77)
	if err != nil {
		t.Fatal(err)
	}

	normalCtx, done := context.WithCancel(ctx)
	defer done()
	var normalID string
	normal, err := NewWorker(client, WorkerOptions{}, fallback.Handle(func(_ context.Context, j Job[int]) error {
		if j.Queue != "normal" || j.Payload != 77 {
			t.Error(j)
		}
		normalID = j.ID
		done()
		return nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	if err = normal.Run(normalCtx); err != nil || normalID != defaultID {
		t.Fatal(normalID, err)
	}
	d := mustClaim(t, urgent.store, time.Second)
	if d.ID != override || d.Queue != urgent.Name() {
		t.Fatal(d)
	}
	ack(t, urgent.store, d)
	var total int
	w, err := NewWorker(client.Queue("mail"), WorkerOptions{},
		welcome.Handle(func(ctx context.Context, j Job[Welcome]) error {
			if j.ID != first || j.Task != welcome.Name() || j.Payload.User != 42 || j.Queue != "mail" || j.Attempt != 1 || j.Generation != 1 || j.CreatedAt.IsZero() || j.MaxAttempts != 2 || j.Timeout != time.Minute {
				t.Error(j)
			}
			total++
			return nil
		}),
		invoice.Handle(func(ctx context.Context, j Job[string]) error {
			deadline, ok := ctx.Deadline()
			if j.ID != second || j.Payload != "paid" || j.MaxAttempts != 1 || j.Timeout != time.Second || !ok || time.Until(deadline) > time.Second {
				t.Error(j)
			}
			total++
			stop()
			return nil
		}))
	if err != nil {
		t.Fatal(err)
	}
	if err = w.Run(ctx); err != nil || total != 2 {
		t.Fatal(total, err)
	}
	expectEmpty(t, c)
}

// Neither retry nor replay consults today's producer routes or policy.
func TestRouteMigration(t *testing.T) {
	ctx, c := t.Context(), testutil.Redis(t)
	task := DefineWith[int]("invoice", TaskOptions{Timeout: 2 * time.Second, MaxAttempts: 2})
	client, err := NewClientWith(c, ClientOptions{Routes: []Route{task.RouteTo("old")}})
	if err != nil {
		t.Fatal(err)
	}
	q := client.Queue("old")
	id, err := task.Enqueue(ctx, client, 42)
	if err != nil {
		t.Fatal(err)
	}
	d := mustClaim(t, q.store, time.Second)
	if _, err = q.store.Start(ctx, d.Credential); err != nil {
		t.Fatal(err)
	}
	if _, err = q.store.Settle(ctx, d.Credential, protocol.Settlement{Action: protocol.Retry}); err != nil {
		t.Fatal(err)
	}

	updated := Define[int](task.Name())
	client, err = NewClientWith(c, ClientOptions{Routes: []Route{updated.RouteTo("new")}})
	if err != nil {
		t.Fatal(err)
	}
	newID, err := updated.Enqueue(ctx, client, 43)
	if err != nil {
		t.Fatal(err)
	}
	next := client.Queue("new")
	fresh := mustClaim(t, next.store, time.Second)
	if fresh.ID != newID || fresh.Queue != "new" || fresh.MaxAttempts != 5 || fresh.Timeout != 30*time.Minute {
		t.Fatal(fresh)
	}
	ack(t, next.store, fresh)
	var calls int
	w, err := NewWorker(q, WorkerOptions{Logger: quiet}, updated.Handle(func(_ context.Context, j Job[int]) error {
		calls++
		if j.ID != id || j.Queue != "old" || j.Payload != 42 || j.MaxAttempts != 2 || j.Timeout != 2*time.Second || !j.CreatedAt.Equal(d.CreatedAt) {
			t.Error(j)
		}
		if calls == 1 {
			if j.Attempt != 2 || j.Generation != 1 {
				t.Error(j)
			}
			return errors.New("exhausted")
		}
		if j.Attempt != 1 || j.Generation != 2 {
			t.Error(j)
		}
		return nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	executeOne(t, w)
	if ok, err := q.Replay(ctx, id, 1); !ok || err != nil {
		t.Fatal(ok, err)
	}
	executeOne(t, w)
	if calls != 2 {
		t.Fatal(calls)
	}
	expectEmpty(t, c)
}

func executeOne(t *testing.T, w *Worker) {
	t.Helper()
	s := w.queue.store
	if err := worker.Execute(t.Context(), s, mustClaim(t, s, w.opts.Lease), w.opts, w.prepare); err != nil {
		t.Fatal(err)
	}
}

func TestUnknownTaskCompatibility(t *testing.T) {
	for _, mode := range []string{"compatible", "limit", "elapsed"} {
		t.Run(mode, func(t *testing.T) {
			ctx, c := t.Context(), testutil.Redis(t)
			client := NewClient(c)
			q := client.Queue("default")
			task := Define[int]("new.v2")
			id, err := task.Enqueue(ctx, client, 1)
			if err != nil {
				t.Fatal(err)
			}
			w, err := NewWorker(client, WorkerOptions{}, Define[int]("old.v1").Handle(func(context.Context, Job[int]) error {
				t.Fatal("wrong handler")
				return nil
			}))
			if err != nil {
				t.Fatal(err)
			}
			executeOne(t, w)
			if mode == "elapsed" {
				keys, err := c.Keys(ctx, "*:firstDefer").Result()
				if err != nil || len(keys) != 1 {
					t.Fatal(keys, err)
				}
				if err = c.HSet(ctx, keys[0], id, 1).Err(); err != nil {
					t.Fatal(err)
				}
			}
			var called bool
			if mode == "compatible" {
				w, err = NewWorker(client, WorkerOptions{}, task.Handle(func(_ context.Context, j Job[int]) error {
					called = true
					if j.Attempt != 1 {
						t.Error(j)
					}
					return nil
				}))
				if err != nil {
					t.Fatal(err)
				}
			}
			n := 2
			if mode == "limit" {
				n = 3
			}
			for i := 1; i < n; i++ {
				keys, err := c.Keys(ctx, "*:delayed").Result()
				if err != nil || len(keys) != 1 {
					t.Fatal(keys, err)
				}
				if err = c.ZAddXX(ctx, keys[0], redis.Z{Member: id, Score: 0}).Err(); err != nil {
					t.Fatal(err)
				}
				executeOne(t, w)
			}
			if mode == "compatible" {
				if !called {
					t.Fatal("compatible handler never ran")
				}
				expectEmpty(t, c)
				return
			}
			dead, err := q.Dead(ctx, 1)
			if err != nil || len(dead) != 1 || dead[0].Task != task.Name() || dead[0].Error != "UnknownTask" || dead[0].Attempts != 0 || dead[0].Deliveries != int64(n) {
				t.Fatal(dead, err)
			}
		})
	}
}

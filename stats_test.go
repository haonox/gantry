package gantry

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/haonox/gantry/internal/protocol"
	"github.com/haonox/gantry/internal/testutil"
	"github.com/redis/go-redis/v9"
)

func snapshot(t *testing.T, q *Queue) QueueStats {
	t.Helper()
	st, err := q.Stats(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	return st
}

func TestQueueStats(t *testing.T) {
	ctx, c := t.Context(), testutil.Redis(t)
	client := NewClient(c)
	q := client.Queue("mail")
	checkEmpty := func(q *Queue) {
		t.Helper()
		st := snapshot(t, q)
		if st.ObservedAt.IsZero() || st != (QueueStats{ObservedAt: st.ObservedAt}) {
			t.Fatal(st)
		}
	}
	checkEmpty(q)
	if n := c.DBSize(ctx).Val(); n != 0 {
		t.Fatal("stats created keys", n)
	}
	task := Define[int]("send")
	for i := range 6 {
		var opts EnqueueOptions
		if i == 5 {
			opts.Delay = time.Hour
		}
		if _, err := task.EnqueueWith(ctx, q, i, opts); err != nil {
			t.Fatal(err)
		}
	}
	claim := func() *protocol.Delivery { return mustClaim(t, q.store, time.Minute) }
	settle := func(d *protocol.Delivery, a protocol.Action) {
		t.Helper()
		if _, err := q.store.Settle(ctx, d.Credential, protocol.Settlement{Action: a}); err != nil {
			t.Fatal(err)
		}
	}
	start := func(d *protocol.Delivery) {
		t.Helper()
		if _, err := q.store.Start(ctx, d.Credential); err != nil {
			t.Fatal(err)
		}
	}
	dead, retry, leased, running := claim(), claim(), claim(), claim()
	settle(dead, protocol.Archive)
	start(retry)
	settle(retry, protocol.Retry)
	start(running)
	start(running)
	// Set known Redis timestamps. Repeated snapshots must not promote, recover
	// or remove overdue members, even with a cold script cache.
	key := func(suffix string) string {
		t.Helper()
		keys, err := c.Keys(ctx, "*:"+suffix).Result()
		if err != nil || len(keys) != 1 {
			t.Fatal(keys, err)
		}
		return keys[0]
	}
	since := c.Time(ctx).Val().Add(-time.Minute).UnixMilli()
	for suffix, id := range map[string]string{"dead": dead.ID, "delayed": retry.ID, "leases": leased.ID} {
		if err := c.ZAddXX(ctx, key(suffix), redis.Z{Member: id, Score: float64(since)}).Err(); err != nil {
			t.Fatal(err)
		}
	}
	head := c.LIndex(ctx, key("ready"), 0).Val()
	if err := c.HSet(ctx, key("readySince"), head, since).Err(); err != nil {
		t.Fatal(err)
	}
	if err := c.ScriptFlush(ctx).Err(); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		st := snapshot(t, q)
		if st.Ready != 1 || st.Scheduled != 1 || st.Retrying != 1 || st.Running != 1 || st.Leased != 1 || st.Dead != 1 || st.Due != 1 || st.ExpiredLeases != 1 {
			t.Fatal(st)
		}
		age := st.ObservedAt.Sub(time.UnixMilli(since))
		if st.OldestReadyAge != age || st.OldestDeadAge != age || st.DueLag != age || st.NextDueAt.UnixMilli() != since {
			t.Fatal(st)
		}
	}
	checkEmpty(client.Queue("other"))
	tenant, err := NewClientWith(c, ClientOptions{Namespace: "another"})
	if err != nil {
		t.Fatal(err)
	}
	checkEmpty(tenant.Queue("mail"))
	settle(running, protocol.Ack)
	if ok, err := q.Replay(ctx, dead.ID, 1); !ok || err != nil {
		t.Fatal(ok, err)
	}
	d := claim()
	if d.ID != head {
		t.Fatal(d)
	}
	settle(d, protocol.Release)
	st := snapshot(t, q)
	if st.Ready != 4 || st.Scheduled != 1 || st.Leased+st.Running+st.Retrying+st.Dead+st.Due+st.ExpiredLeases != 0 || st.OldestReadyAge >= time.Minute || st.NextDueAt.Before(st.ObservedAt) {
		t.Fatal(st)
	}
	if err := c.Del(ctx, key("readySince")).Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := q.Stats(ctx); err == nil {
		t.Fatal("reported a misleading age with missing metadata")
	}
	if d := claim(); d.ID != dead.ID {
		t.Fatal("old jobs must remain consumable", d)
	}
	if _, err := client.Queue("").Stats(ctx); err == nil {
		t.Fatal("invalid queue")
	}
}

type eventSink struct {
	slog.Handler
	events chan string
}

func (s eventSink) WithAttrs([]slog.Attr) slog.Handler { return s }
func (s eventSink) Handle(_ context.Context, r slog.Record) error {
	var msg strings.Builder
	msg.WriteString(r.Message)
	r.Attrs(func(a slog.Attr) bool { msg.WriteString(" " + a.String()); return true })
	s.events <- msg.String()
	return nil
}

func TestDeadCapacityAndRedaction(t *testing.T) {
	ctx, c := t.Context(), testutil.Redis(t)
	q := NewClient(c).Queue("mail")
	task := Define[string]("welcome")
	const secret = "private-request-token"
	for i := range 12 {
		if _, err := task.EnqueueWith(ctx, q, secret, EnqueueOptions{IdempotencyKey: fmt.Sprintf("%s-%d", secret, i)}); err != nil {
			t.Fatal(err)
		}
	}
	events := make(chan string, 32)
	sink := eventSink{Handler: slog.NewTextHandler(io.Discard, nil), events: events}
	w, err := NewWorker(q, WorkerOptions{Logger: slog.New(sink), MaxDeadJobs: 5},
		task.Handle(func(context.Context, Job[string]) error { return fmt.Errorf("%s: %w", secret, ErrNoRetry) }))
	if err != nil {
		t.Fatal(err)
	}
	run, stop := context.WithTimeout(ctx, 5*time.Second)
	defer stop()
	done := make(chan error, 1)
	go func() { done <- w.Run(run) }()
	eventually(t, 3*time.Second, "capacity cleanup and warnings", func() bool {
		return w.Stats().DeadRemoved == 7 && len(events) >= 13
	})
	stop()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if st := snapshot(t, q); st.Dead != 5 || st.Ready != 0 {
		t.Fatal(st)
	}
	warnings := 0
	for len(events) > 0 {
		msg := <-events
		if strings.Contains(msg, secret) {
			t.Fatal("job contents leaked into logs")
		}
		if strings.Contains(msg, "near retention limit") {
			warnings++
			if !strings.Contains(msg, "count=4") {
				t.Fatal(msg)
			}
		}
	}
	if warnings != 1 {
		t.Fatal(warnings)
	}
	if _, err := NewWorker(q, WorkerOptions{MaxDeadJobs: -1}, task.Handle(func(context.Context, Job[string]) error { return nil })); err == nil {
		t.Fatal("negative retention")
	}
}

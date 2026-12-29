package gantry

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/haonox/gantry/internal/protocol"
	"github.com/haonox/gantry/internal/testutil"
	"github.com/haonox/gantry/internal/worker"
)

func TestCancelReadyFIFO(t *testing.T) {
	ctx, c := t.Context(), testutil.Redis(t)
	q := NewClient(c).Queue("mail")
	var ids [5]string
	for i := range ids {
		id, err := Define[int]("welcome").Enqueue(ctx, q, i)
		if err != nil {
			t.Fatal(err)
		}
		ids[i] = id
	}
	for _, idx := range []int{2, 0, 4} {
		if ok, err := q.Cancel(ctx, ids[idx]); err != nil || !ok {
			t.Fatal(ok, err)
		}
		if _, found, err := q.Inspect(ctx, ids[idx]); found || err != nil {
			t.Fatal(found, err)
		}
	}
	if stats := snapshot(t, q); stats.Ready != 2 {
		t.Fatal(stats)
	}
	for _, idx := range []int{1, 3} {
		d := mustClaim(t, q.store, time.Minute)
		if d.ID != ids[idx] {
			t.Fatal(d.ID)
		}
		ack(t, q.store, d)
		if ok, err := q.Cancel(ctx, d.ID); err != nil || ok {
			t.Fatal(ok, err)
		}
	}
	expectEmpty(t, c)
}

func TestCancelScheduledKeepsDeduplicationWindow(t *testing.T) {
	ctx, c := t.Context(), testutil.Redis(t)
	q := NewClient(c).Queue("orders")
	task := Define[int]("close")
	opts := EnqueueOptions{Delay: 30 * time.Minute, IdempotencyKey: "order/42", DeduplicationWindow: time.Hour}
	id, err := task.EnqueueWith(ctx, q, 42, opts)
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := q.Cancel(ctx, id); err != nil || !ok {
		t.Fatal(ok, err)
	}
	_, original := expiry(t, c)
	if ok, err := q.Cancel(ctx, id, 1); err != nil || !ok {
		t.Fatal(ok, err)
	}
	if _, now := expiry(t, c); now != original {
		t.Fatal("sliding deduplication window")
	}
	if got, err := task.EnqueueWith(ctx, q, 42, opts); err != nil || got != id {
		t.Fatal(got, err)
	}
	if _, err := task.EnqueueWith(ctx, q, 43, opts); !errors.Is(err, ErrIdempotencyConflict) {
		t.Fatal(err)
	}
	if stats := snapshot(t, q); stats.Scheduled != 0 || !stats.NextDueAt.IsZero() {
		t.Fatal(stats)
	}
	expireBinding(t, c)
	if got, err := task.EnqueueWith(ctx, q, 42, opts); err != nil || got == id {
		t.Fatal(got, err)
	}
	if ok, err := q.Cancel(ctx, id); !ok || err != nil || snapshot(t, q).Scheduled != 1 {
		t.Fatal("old receipt affected new job", ok, err)
	}
}

func TestCancelGenerationAndConflicts(t *testing.T) {
	ctx, c := t.Context(), testutil.Redis(t)
	q := NewClient(c).Queue("mail")
	if ok, err := (*Queue)(nil).Cancel(ctx, "j"); ok || err == nil {
		t.Fatal(ok, err)
	}
	if ok, err := q.Cancel(ctx, ""); ok || err == nil {
		t.Fatal(ok, err)
	}
	for _, g := range [][]int64{{0}, {-1}, {1, 2}} {
		if ok, err := q.Cancel(ctx, "j", g...); ok || err == nil {
			t.Fatal(g, ok, err)
		}
	}
	id, err := Define[int]("mail").Enqueue(ctx, q, 42)
	if err != nil {
		t.Fatal(err)
	}
	conflict := func() {
		t.Helper()
		if ok, err := q.Cancel(ctx, id); ok || !errors.Is(err, ErrConflict) {
			t.Fatal(ok, err)
		}
	}
	d := mustClaim(t, q.store, time.Minute)
	if _, err := q.store.Start(ctx, d.Credential); err != nil {
		t.Fatal(err)
	}
	conflict()
	if _, err := q.store.Settle(ctx, d.Credential, protocol.Settlement{Action: protocol.Archive, Reason: "bad"}); err != nil {
		t.Fatal(err)
	}
	conflict()
	if ok, err := q.Replay(ctx, id, 1); !ok || err != nil {
		t.Fatal(ok, err)
	}
	conflict()
	if ok, err := q.Cancel(ctx, id, 2); err != nil || !ok {
		t.Fatal(ok, err)
	}
	tenant, err := NewClientWith(c, ClientOptions{Namespace: "other"})
	if err != nil {
		t.Fatal(err)
	}
	for _, other := range []*Queue{tenant.Queue("mail"), NewClient(c).Queue("other")} {
		if ok, err := other.Cancel(ctx, id, 2); err != nil || ok {
			t.Fatal(ok, err)
		}
	}
	if ok, err := q.Cancel(ctx, id); err != nil || ok {
		t.Fatal("receipt crossed generations", ok, err)
	}
	expectEmpty(t, c)
}

func TestCancelSocketLoss(t *testing.T) {
	ctx, n := t.Context(), testutil.NewNode(t, false)
	var armed atomic.Bool
	lost := make(chan struct{})
	q := NewClient(lossPool(t, n, &armed, lost)).Queue("mail")
	if ok, err := q.Cancel(ctx, "warmup"); ok || err != nil {
		t.Fatal(ok, err)
	}
	id, err := Define[int]("mail").Enqueue(ctx, q, 42)
	if err != nil {
		t.Fatal(err)
	}
	armed.Store(true)
	if ok, err := q.Cancel(ctx, id); ok || !errors.Is(err, ErrOutcomeUnknown) || armed.Load() {
		t.Fatal(ok, err)
	}
	expectEmpty(t, n.Client)
	if ok, err := NewClient(n.Client).Queue("mail").Cancel(ctx, id); !ok || err != nil {
		t.Fatal(ok, err)
	}
}

// Hold one preparation across a renewal. Its sibling must keep renewing,
// and the revoked slot must be available for a subsequent delivery.
func TestCancelWorkerRenewal(t *testing.T) {
	ctx, stop := context.WithTimeout(t.Context(), 8*time.Second)
	defer stop()
	c := testutil.Redis(t)
	q := NewClient(c).Queue("mail")
	task := Define[int]("welcome")
	for i := range 3 {
		if _, err := task.Enqueue(ctx, q, i); err != nil {
			t.Fatal(err)
		}
	}
	entered, resume, finish := make(chan string, 1), make(chan struct{}), make(chan struct{})
	reg := task.Handle(func(ctx context.Context, j Job[int]) error {
		switch j.Payload {
		case 0:
			t.Error("revoked delivery entered handler")
		case 1:
			select {
			case <-finish:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	})
	prepare := reg.prepare
	reg.prepare = func(d *protocol.Delivery) (worker.Invoke, error) {
		if string(d.Payload) == "0" {
			entered <- d.ID
			select {
			case <-resume:
			case <-ctx.Done():
			}
		}
		return prepare(d)
	}
	w, err := NewWorker(q, WorkerOptions{Concurrency: 2, ClaimBatchSize: 2, LeaseDuration: 900 * time.Millisecond, Logger: quiet}, reg)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx); close(done) }()
	defer func() { stop(); <-done }()
	select {
	case id := <-entered:
		if ok, err := q.Cancel(ctx, id); err != nil || !ok {
			t.Fatal(ok, err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	before := w.Stats().Renewals
	eventually(t, 3*time.Second, "sibling renewal", func() bool { return w.Stats().Renewals > before })
	close(resume)
	eventually(t, 3*time.Second, "next delivery", func() bool { return w.Stats().Confirmed == 1 && w.Stats().Canceled == 1 })
	close(finish)
	eventually(t, time.Second, "sibling settlement", func() bool { return w.Stats().Confirmed == 2 })
	stop()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if st := w.Stats(); st.Claims != 3 || st.Canceled != 1 || st.LeaseLosses != 0 || st.Unconfirmed != 0 || st.Reserved != 0 || st.StorageRetries != 0 {
		t.Fatal(st)
	}
	expectEmpty(t, c)
}

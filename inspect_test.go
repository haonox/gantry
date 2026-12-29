package gantry

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/haonox/gantry/internal/protocol"
	"github.com/haonox/gantry/internal/testutil"
)

func TestInspectJob(t *testing.T) {
	ctx, c := t.Context(), testutil.Redis(t)
	q := NewClient(c).Queue("mail")
	task := DefineWith[int]("send:v1", TaskOptions{MaxAttempts: 2, Timeout: 1<<63 - 1})
	opts := EnqueueOptions{IdempotencyKey: "order/42"}
	id, err := task.EnqueueWith(ctx, q, 42, opts)
	if err != nil {
		t.Fatal(err)
	}
	var created time.Time
	check := func(state JobState, gen, deliveries int64, attempts int) JobInfo {
		t.Helper()
		info, ok, err := q.Inspect(ctx, id)
		if err != nil || !ok {
			t.Fatal(ok, err)
		}
		if created.IsZero() {
			created = info.CreatedAt
		}
		if info.ID != id || info.Task != task.Name() || info.Queue != q.Name() ||
			info.State != state || info.Generation != gen || info.Deliveries != deliveries ||
			info.Attempts != attempts || info.MaxAttempts != 2 || info.Timeout != 1<<63-1 ||
			info.CreatedAt.IsZero() || info.CreatedAt != created || info.ObservedAt.Before(created) {
			t.Fatalf("unexpected snapshot: %+v", info)
		}
		if info.ReadySince.IsZero() != (state != StateReady) ||
			info.DueAt.IsZero() != (state != StateScheduled && state != StateRetrying) ||
			info.LeaseExpiresAt.IsZero() != (state != StateLeased && state != StateRunning) ||
			info.FailedAt.IsZero() != (state != StateDead) {
			t.Fatalf("unexpected timestamps: %+v", info)
		}
		return info
	}
	missing := func(q *Queue) {
		t.Helper()
		if info, ok, err := q.Inspect(ctx, id); err != nil || ok || info != (JobInfo{}) {
			t.Fatal(info, ok, err)
		}
	}
	missing(NewClient(c).Queue("other"))
	tenant, err := NewClientWith(c, ClientOptions{Namespace: "other"})
	if err != nil {
		t.Fatal(err)
	}
	missing(tenant.Queue("mail"))
	check(StateReady, 1, 0, 0)
	claim := func() *protocol.Delivery {
		t.Helper()
		d := mustClaim(t, q.store, time.Minute)
		if d.ID != id {
			t.Fatal(d.ID)
		}
		return d
	}
	start := func(d *protocol.Delivery) {
		t.Helper()
		if _, err := q.store.Start(ctx, d.Credential); err != nil {
			t.Fatal(err)
		}
	}
	settle := func(d *protocol.Delivery, action protocol.Action) {
		t.Helper()
		if _, err := q.store.Settle(ctx, d.Credential, protocol.Settlement{Action: action}); err != nil {
			t.Fatal(err)
		}
	}
	d := claim()
	lease := check(StateLeased, 1, 1, 0)
	start(d)
	if running := check(StateRunning, 1, 1, 1); running.LeaseExpiresAt != lease.LeaseExpiresAt {
		t.Fatal("inspection changed the lease")
	}
	settle(d, protocol.Retry)
	if retry := check(StateRetrying, 1, 1, 1); retry.DueAt.After(retry.ObservedAt) {
		t.Fatal("retry should already be due")
	}
	d = claim()
	start(d)
	settle(d, protocol.Retry)
	dead := check(StateDead, 1, 2, 2)
	if ok, err := q.Replay(ctx, id, dead.Generation); err != nil || !ok {
		t.Fatal(ok, err)
	}
	check(StateReady, 2, 2, 0)
	d = claim()
	start(d)
	settle(d, protocol.Ack)
	missing(q)
	// A retained business key and settlement receipt do not imply a live job.
	if got, err := task.EnqueueWith(ctx, q, 42, opts); err != nil || got != id {
		t.Fatal(got, err)
	}
	missing(q)
}

func TestInspectScheduledAndInvalidRequests(t *testing.T) {
	ctx, c := t.Context(), testutil.Redis(t)
	client := NewClient(c)
	q := client.Queue("mail")
	id, err := Define[int]("later").EnqueueWith(ctx, q, 1, EnqueueOptions{Delay: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	info, ok, err := q.Inspect(ctx, id)
	if err != nil || !ok || info.State != StateScheduled || info.DueAt.Sub(info.CreatedAt) != time.Hour || info.Deliveries != 0 {
		t.Fatal(info, ok, err)
	}
	for _, invalid := range []*Queue{nil, client.Queue("")} {
		if _, ok, err := invalid.Inspect(ctx, id); ok || err == nil {
			t.Fatal("accepted invalid queue")
		}
	}
	if _, ok, err := q.Inspect(ctx, ""); ok || err == nil {
		t.Fatal("accepted empty ID")
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, ok, err := q.Inspect(canceled, id); ok || !errors.Is(err, context.Canceled) {
		t.Fatal(ok, err)
	}
}

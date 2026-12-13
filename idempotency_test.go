package gantry

import (
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/haonox/gantry/internal/protocol"
	"github.com/haonox/gantry/internal/testutil"
	"github.com/redis/go-redis/v9"
)

// T06. Use independent Redis pools and a shared business request.
func TestConcurrentIdempotentEnqueue(t *testing.T) {
	ctx, c := t.Context(), testutil.Redis(t)
	task := Define[int]("charge")
	opts := EnqueueOptions{IdempotencyKey: "order:123"}
	const count = 32
	var ids [count]string
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range ids {
		pool := redis.NewClient(c.Options())
		wg.Go(func() {
			defer pool.Close()
			<-start
			id, err := task.EnqueueWith(ctx, NewClient(pool), 42, opts)
			if err != nil || id == "" {
				t.Error(id, err)
			}
			ids[i] = id
		})
	}
	close(start)
	wg.Wait()
	for _, id := range ids {
		if id != ids[0] {
			t.Fatalf("distinct job IDs %v", ids)
		}
	}
	client := NewClient(c)
	q := client.Queue("default")
	explicit := EnqueueOptions{IdempotencyKey: opts.IdempotencyKey, MaxAttempts: 5, Timeout: 30 * time.Minute, DeduplicationWindow: 24 * time.Hour}
	if got, err := task.EnqueueWith(ctx, q, 42, explicit); err != nil || got != ids[0] {
		t.Fatal(got, err)
	}
	for _, change := range []EnqueueOptions{{Delay: 1}, {Timeout: 1}, {MaxAttempts: 1}, {DeduplicationWindow: time.Hour}, {}} {
		payload := 42
		if change == (EnqueueOptions{}) {
			payload = 43
		}
		change.IdempotencyKey = opts.IdempotencyKey
		if got, err := task.EnqueueWith(ctx, q, payload, change); got != "" || !errors.Is(err, ErrIdempotencyConflict) {
			t.Fatal(change, got, err)
		}
	}
	d := mustClaim(t, q.store, time.Minute)
	if d.ID != ids[0] || string(d.Payload) != "42" {
		t.Fatal(d)
	}
	ack(t, q.store, d)
	if got, err := task.EnqueueWith(ctx, client, 42, opts); err != nil || got != ids[0] {
		t.Fatal(got, err)
	}
	if another, err := q.store.Claim(ctx, time.Minute); err != nil || another != nil {
		t.Fatal("duplicate job", another, err)
	}
}

func TestIdempotencyScope(t *testing.T) {
	c := testutil.Redis(t)
	task := Define[int]("invoice")
	client := NewClient(c)
	tenant, err := NewClientWith(c, ClientOptions{Namespace: "tenant"})
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	submit := func(task Task[int], dest Destination, key string) {
		t.Helper()
		id, err := task.EnqueueWith(t.Context(), dest, 42, EnqueueOptions{IdempotencyKey: key})
		if err != nil || seen[id] || id == "" {
			t.Fatal(id, err)
		}
		seen[id] = true
	}
	submit(task, client, "a")
	submit(task, tenant, "a")
	submit(task, client.Queue("urgent"), "a")
	submit(Define[int]("welcome"), client, "a")
	submit(task, client, "b")
	submit(task, client, "")
	submit(task, client, "")
}

func expiry(t *testing.T, c *redis.Client) (string, redis.Z) {
	t.Helper()
	keys, err := c.Keys(t.Context(), "*:expirations").Result()
	if err != nil || len(keys) != 1 {
		t.Fatal(keys, err)
	}
	rows, err := c.ZRangeWithScores(t.Context(), keys[0], 0, -1).Result()
	if err != nil || len(rows) != 1 {
		t.Fatal(rows, err)
	}
	return keys[0], rows[0]
}

func expireBinding(t *testing.T, c *redis.Client) {
	t.Helper()
	key, z := expiry(t, c)
	z.Score = 0
	if err := c.ZAddXX(t.Context(), key, z).Err(); err != nil {
		t.Fatal(err)
	}
}

func TestTerminalWindow(t *testing.T) {
	ctx, c := t.Context(), testutil.Redis(t)
	q := NewClient(c).Queue("mail")
	task := Define[string]("receipt")
	opts := EnqueueOptions{IdempotencyKey: "order:1", Delay: time.Hour, DeduplicationWindow: time.Minute}
	enqueue := func() string {
		t.Helper()
		id, err := task.EnqueueWith(ctx, q, "paid", opts)
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	id := enqueue()
	promote := func() {
		t.Helper()
		keys, err := c.Keys(ctx, "*:delayed").Result()
		if err != nil || len(keys) != 1 {
			t.Fatal(keys, err)
		}
		due, err := c.ZScore(ctx, keys[0], id).Result()
		if err != nil || due <= 0 || enqueue() != id || c.ZScore(ctx, keys[0], id).Val() != due {
			t.Fatal("duplicate rescheduled", due, err)
		}
		if err = c.ZAddXX(ctx, keys[0], redis.Z{Member: id, Score: 0}).Err(); err != nil {
			t.Fatal(err)
		}
	}
	promote()
	d := mustClaim(t, q.store, time.Minute)
	if _, err := q.store.Start(ctx, d.Credential); err != nil {
		t.Fatal(err)
	}
	if _, err := q.store.Settle(ctx, d.Credential, protocol.Settlement{Action: protocol.Retry, Delay: time.Hour}); err != nil {
		t.Fatal(err)
	}
	promote()
	d = mustClaim(t, q.store, time.Minute)
	if keys, err := c.Keys(ctx, "*:expirations").Result(); err != nil || len(keys) != 0 || enqueue() != id {
		t.Fatal("active binding expires", keys, err)
	}
	before := c.Time(ctx).Val()
	ack(t, q.store, d)
	after := c.Time(ctx).Val()
	_, z := expiry(t, c)
	if int64(z.Score) < before.Add(time.Minute).UnixMilli() || int64(z.Score) > after.Add(time.Minute).UnixMilli() {
		t.Fatal(z)
	}
	if enqueue() != id {
		t.Fatal("lost binding after ACK")
	}
	if _, next := expiry(t, c); next != z {
		t.Fatal("window extended")
	}
	expireBinding(t, c)
	if enqueue() == id {
		t.Fatal("expired binding still active")
	}
}

// T07. Exercise a second death, stale management requests, and a late ACK.
func TestReplayBindingAndHistory(t *testing.T) {
	for _, mode := range []string{"active", "expired", "reassigned"} {
		t.Run(mode, func(t *testing.T) {
			ctx, c := t.Context(), testutil.Redis(t)
			task := Define[int]("charge")
			q := NewClient(c).Queue("billing")
			enqueue := func() string {
				t.Helper()
				id, err := task.EnqueueWith(ctx, q, 42, EnqueueOptions{IdempotencyKey: "order:1"})
				if err != nil {
					t.Fatal(err)
				}
				return id
			}
			id := enqueue()
			die := func(reason string) *protocol.Delivery {
				t.Helper()
				d := mustClaim(t, q.store, time.Minute)
				if n, err := q.store.Start(ctx, d.Credential); err != nil || n != 1 {
					t.Fatal(n, err)
				}
				if _, err := q.store.Settle(ctx, d.Credential, protocol.Settlement{Action: protocol.Archive, Reason: reason}); err != nil {
					t.Fatal(err)
				}
				return d
			}
			old := die("first")
			if enqueue() != id {
				t.Fatal("unbound on death")
			}
			if mode != "active" {
				expireBinding(t, c)
			}
			if mode == "reassigned" {
				newID := enqueue()
				if newID == id {
					t.Fatal("expired key was reused")
				}
				if ok, err := q.Replay(ctx, id, 1); ok || !errors.Is(err, ErrIdempotencyConflict) {
					t.Fatal(ok, err)
				}
				if ok, err := q.Discard(ctx, id, 1); !ok || err != nil {
					t.Fatal(ok, err)
				}
				if enqueue() != newID {
					t.Fatal("replacement binding lost")
				}
				d := mustClaim(t, q.store, time.Minute)
				if d.ID != newID {
					t.Fatal(d)
				}
				ack(t, q.store, d)
				return
			}
			if ok, err := q.Replay(ctx, id, 1); !ok || err != nil {
				t.Fatal(ok, err)
			}
			if keys, err := c.Keys(ctx, "*:expirations").Result(); err != nil || len(keys) != 0 || enqueue() != id {
				t.Fatal(keys, err)
			}
			next := die("second")
			if next.ID != id || next.Generation != 2 || next.Deliveries != 2 {
				t.Fatal(next)
			}
			if _, err := q.store.Settle(ctx, old.Credential, protocol.Settlement{Action: protocol.Ack}); !errors.Is(err, ErrConflict) {
				t.Fatal(err)
			}
			for _, op := range []func() (bool, error){
				func() (bool, error) { return q.Replay(ctx, id, 1) },
				func() (bool, error) { return q.Discard(ctx, id, 1) },
			} {
				if ok, err := op(); ok || !errors.Is(err, ErrConflict) {
					t.Fatal(ok, err)
				}
			}
			rows, err := q.Dead(ctx, 1)
			if err != nil || len(rows) != 1 {
				t.Fatal(rows, err)
			}
			j := rows[0]
			if j.Generation != 2 || j.Task != task.Name() || j.Error != "second" || j.PreviousError != "first" || j.PreviousAttempts != 1 || j.PreviousFailedAt.IsZero() || j.Attempts != 1 {
				t.Fatal(j)
			}
			if ok, err := q.Discard(ctx, id, 2); !ok || err != nil || enqueue() != id {
				t.Fatal(ok, err)
			}
		})
	}
}

// After expiry the replay and a new request race to acquire the same key.
// Either winner is valid, but both callers must agree on who owns it.
func TestReplayRacesEnqueue(t *testing.T) {
	ctx, c := t.Context(), testutil.Redis(t)
	q := NewClient(c).Queue("mail")
	task := Define[int]("receipt")
	opts := EnqueueOptions{IdempotencyKey: "order"}
	old, err := task.EnqueueWith(ctx, q, 42, opts)
	if err != nil {
		t.Fatal(err)
	}
	d := mustClaim(t, q.store, time.Minute)
	if _, err := q.store.Settle(ctx, d.Credential, protocol.Settlement{Action: protocol.Archive, Reason: "failed"}); err != nil {
		t.Fatal(err)
	}
	expireBinding(t, c)
	var replayed bool
	var replayErr, enqueueErr error
	var id string
	start := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() { <-start; replayed, replayErr = q.Replay(ctx, old, 1) })
	wg.Go(func() { <-start; id, enqueueErr = task.EnqueueWith(ctx, q, 42, opts) })
	close(start)
	wg.Wait()
	if enqueueErr != nil {
		t.Fatal(enqueueErr)
	}
	if replayed {
		if replayErr != nil || id != old {
			t.Fatal(replayErr, id, old)
		}
	} else if !errors.Is(replayErr, ErrIdempotencyConflict) || id == old {
		t.Fatal(replayErr, id, old)
	}
	winner := mustClaim(t, q.store, time.Minute)
	if winner.ID != id {
		t.Fatal(winner, id)
	}
	ack(t, q.store, winner)
	if d, err := q.store.Claim(ctx, time.Minute); err != nil || d != nil {
		t.Fatal(d, err)
	}
}

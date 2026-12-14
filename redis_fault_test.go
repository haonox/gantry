package gantry

import (
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/haonox/gantry/internal/protocol"
	"github.com/haonox/gantry/internal/testutil"
	"github.com/redis/go-redis/v9"
)

func eventually(t *testing.T, timeout time.Duration, what string, check func() bool) {
	t.Helper()
	for deadline := time.Now().Add(timeout); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		if check() {
			return
		}
	}
	t.Fatalf("timed out waiting for %s", what)
}

func faultPool(t *testing.T, n *testutil.Node, configure func(*redis.Options)) *redis.Client {
	t.Helper()
	o := &redis.Options{Network: "unix", Addr: n.Socket, MaxRetries: -1, DialerRetries: 1, PoolSize: 1, MaxActiveConns: 1,
		ReadTimeout: 100 * time.Millisecond, WriteTimeout: 100 * time.Millisecond, ContextTimeoutEnabled: true}
	if configure != nil {
		configure(o)
	}
	c := redis.NewClient(o)
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func serveFaultJob(t *testing.T, pool *redis.Client, lease time.Duration, h Handler[int]) (*Worker, context.CancelFunc, <-chan error) {
	t.Helper()
	ctx, stop := context.WithTimeout(t.Context(), 12*time.Second)
	w, err := NewWorker(NewClient(pool), WorkerOptions{Logger: quiet, LeaseDuration: lease, MaxPollInterval: 20 * time.Millisecond,
		DrainTimeout: time.Second, ShutdownTimeout: 2 * time.Second}, Define[int]("test").Handle(h))
	if err != nil {
		stop()
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx); close(done) }()
	t.Cleanup(func() { stop(); <-done })
	return w, stop, done
}

// Pause the real server through an attempted renewal, then observe a
// confirmed renewal before allowing the original invocation to complete.
func TestShortRedisInterruption(t *testing.T) {
	n := testutil.NewNode(t, false)
	ctx := t.Context()
	if _, err := Define[int]("test").Enqueue(ctx, NewClient(n.Client), 42); err != nil {
		t.Fatal(err)
	}
	entered, finish := make(chan struct{}, 1), make(chan struct{})
	w, stop, done := serveFaultJob(t, faultPool(t, n, nil), 1800*time.Millisecond, func(ctx context.Context, j Job[int]) error {
		select {
		case entered <- struct{}{}:
		default:
		}
		select {
		case <-finish:
			return ctx.Err()
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("no handler")
	}
	if err := n.Client.Do(ctx, "CLIENT", "PAUSE", 1000, "ALL").Err(); err != nil {
		t.Fatal(err)
	}
	eventually(t, 3*time.Second, "renewal after socket timeout", func() bool {
		st := w.Stats()
		return st.StorageRetries > 0 && st.Renewals > 0
	})
	stop()
	close(finish)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if st := w.Stats(); st.Claims != 1 || st.LeaseLosses != 0 || st.Unconfirmed != 0 {
		t.Fatal(st)
	}
	expectEmpty(t, n.Client)
}

// SIGKILL after Start, keep Redis down beyond the lease, then reload the same
// AOF. The old handler cannot commit a late success or get a free attempt.
func TestRedisCrashAndAOFRecovery(t *testing.T) {
	n := testutil.NewNode(t, false, "--appendonly", "yes", "--appendfsync", "always")
	ctx := t.Context()
	client := NewClient(n.Client)
	task := Define[int]("test")
	opts := EnqueueOptions{IdempotencyKey: "request"}
	id, err := task.EnqueueWith(ctx, client, 42, opts)
	if err != nil {
		t.Fatal(err)
	}
	entered := make(chan struct{})
	canceled := make(chan error, 1)
	recovered := make(chan Job[int], 1)
	w, stop, done := serveFaultJob(t, faultPool(t, n, nil), 400*time.Millisecond, func(ctx context.Context, j Job[int]) error {
		if j.Attempt == 1 {
			close(entered)
			<-ctx.Done()
			canceled <- context.Cause(ctx)
			return nil
		}
		recovered <- j
		return nil
	})
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("no handler")
	}
	n.Kill()
	select {
	case cause := <-canceled:
		if !errors.Is(cause, protocol.ErrLeaseLost) {
			t.Fatal(cause)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("handler still authorized")
	}
	eventually(t, time.Second, "claim after lease loss", func() bool { return w.Stats().LeaseLosses == 1 && w.Stats().StorageRetries > 0 })
	n.Start(t)
	select {
	case j := <-recovered:
		if j.ID != id || j.Attempt != 2 || j.Payload != 42 || j.Generation != 1 {
			t.Fatal(j)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("missing redelivery", w.Stats())
	}
	stop()
	if err = <-done; err != nil || w.Stats().Claims != 2 {
		t.Fatal(err, w.Stats())
	}
	if got, err := task.EnqueueWith(ctx, client, 42, opts); err != nil || got != id {
		t.Fatal(got, err)
	}
	if st, err := client.Queue("default").Stats(ctx); err != nil || st.Ready+st.Running+st.Dead+st.Retrying != 0 {
		t.Fatal(st, err)
	}
}

// This test deliberately waits for replication. Promotion cannot restore a
// write that never reached the replica. The dialer models endpoint discovery.
func TestRedisReplicaPromotion(t *testing.T) {
	if testing.Short() {
		t.Skip("starts primary and replica")
	}
	primary := testutil.NewNode(t, true)
	replica := testutil.NewNode(t, false)
	ctx := t.Context()
	if err := replica.Client.Do(ctx, "REPLICAOF", "127.0.0.1", primary.Port).Err(); err != nil {
		t.Fatal(err)
	}
	eventually(t, 6*time.Second, "initial replication", func() bool {
		return primary.Client.Wait(ctx, 1, 150*time.Millisecond).Val() == 1
	})
	var target atomic.Pointer[testutil.Node]
	target.Store(primary)
	pool := faultPool(t, primary, func(o *redis.Options) {
		o.Dialer = func(ctx context.Context, network, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, network, target.Load().Socket)
		}
	})
	if _, err := Define[int]("test").Enqueue(ctx, NewClient(primary.Client), 42); err != nil {
		t.Fatal(err)
	}
	entered, finish := make(chan struct{}, 1), make(chan struct{})
	w, stop, done := serveFaultJob(t, pool, 3*time.Second, func(ctx context.Context, j Job[int]) error {
		entered <- struct{}{}
		select {
		case <-finish:
			return ctx.Err()
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("missing invocation")
	}
	// A write on the control connection follows the worker's Start. WAIT
	// applies to that connection's last write, not another client's offset.
	if err := primary.Client.Set(ctx, "barrier", "started", 0).Err(); err != nil {
		t.Fatal(err)
	}
	if count, err := primary.Client.Wait(ctx, 1, time.Second).Result(); err != nil || count != 1 {
		t.Fatal(count, err)
	}
	if replica.Client.Get(ctx, "barrier").Val() != "started" {
		t.Fatal("missing barrier")
	}
	primary.Kill()
	if err := replica.Client.Do(ctx, "REPLICAOF", "NO", "ONE").Err(); err != nil {
		t.Fatal(err)
	}
	target.Store(replica)
	q := NewClient(replica.Client).Queue("default")
	if st, err := q.Stats(ctx); err != nil || st.Running != 1 {
		t.Fatal(st, err)
	}
	prior := w.Stats().Renewals
	eventually(t, 4*time.Second, "renewal on promoted node", func() bool { return w.Stats().Renewals > prior })
	stop()
	close(finish)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if st := w.Stats(); st.Claims != 1 || st.LeaseLosses != 0 || st.Unconfirmed != 0 {
		t.Fatal(st)
	}
	if st, err := q.Stats(ctx); err != nil || st.Running+st.Dead+st.Retrying+st.Ready != 0 {
		t.Fatal(st, err)
	}
}

// Read real bytes from Redis, then close the connection before go-redis can
// decode the reply. The tests arm this at a known Claim or ACK boundary.
type loseResponse struct {
	net.Conn
	armed *atomic.Bool
	lost  chan struct{}
}

func (c *loseResponse) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if n > 0 && c.armed.CompareAndSwap(true, false) {
		_ = c.Conn.Close()
		close(c.lost)
		return 0, io.ErrUnexpectedEOF
	}
	return n, err
}

func lossPool(t *testing.T, n *testutil.Node, armed *atomic.Bool, lost chan struct{}) *redis.Client {
	t.Helper()
	return faultPool(t, n, func(o *redis.Options) {
		o.Dialer = func(ctx context.Context, network, addr string) (net.Conn, error) {
			conn, err := (&net.Dialer{}).DialContext(ctx, network, addr)
			if err != nil {
				return nil, err
			}
			return &loseResponse{Conn: conn, armed: armed, lost: lost}, nil
		}
	})
}

// Lose the actual socket reply after all four leases are in Redis.
// A fifth job stays ready until the uncertain reservations expire.
func TestRedisBatchClaimSocketLoss(t *testing.T) {
	n := testutil.NewNode(t, false)
	ctx, stop := context.WithTimeout(t.Context(), 8*time.Second)
	defer stop()
	var armed atomic.Bool
	lost := make(chan struct{})
	pool := lossPool(t, n, &armed, lost)
	client := NewClient(pool)
	q := client.Queue("default")
	const lease = time.Second
	// Warm both the script cache and connection before arming the next read.
	if _, err := q.store.Poll(ctx, lease, protocol.DeadRetention{}, 4); err != nil {
		t.Fatal(err)
	}
	task := DefineWith[int]("test", TaskOptions{MaxAttempts: 1})
	ids := make([]string, 5)
	for i := range ids {
		id, err := task.Enqueue(ctx, client, i)
		if err != nil {
			t.Fatal(err)
		}
		ids[i] = id
	}
	var seen [5]atomic.Int32
	w, err := NewWorker(q, WorkerOptions{Concurrency: 4, ClaimBatchSize: 4, LeaseDuration: lease, Logger: quiet},
		task.Handle(func(_ context.Context, j Job[int]) error {
			if j.Payload < 0 || j.Payload >= len(ids) || j.ID != ids[j.Payload] || j.Attempt != 1 || seen[j.Payload].Add(1) != 1 {
				t.Errorf("invalid delivery: %+v", j)
			}
			return nil
		}))
	if err != nil {
		t.Fatal(err)
	}
	armed.Store(true)
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx); close(done) }()
	defer func() { stop(); <-done }()
	select {
	case <-lost:
	case <-ctx.Done():
		t.Fatal("no claim reply intercepted")
	}
	eventually(t, 500*time.Millisecond, "unknown reservation", func() bool { return w.Stats().StorageRetries > 0 })
	st, err := NewClient(n.Client).Queue("default").Stats(ctx)
	if err != nil || st.Ready != 1 || st.Leased != 4 || st.Running != 0 || w.Stats().Reserved != 4 || w.Stats().Claims != 0 {
		t.Fatal(st, w.Stats(), err)
	}
	eventually(t, 5*time.Second, "expired batch recovered", func() bool { return w.Stats().Confirmed == 5 })
	stop()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if stats := w.Stats(); stats.Claims != 5 || stats.Reserved != 0 || stats.LeaseLosses != 0 || stats.Unconfirmed != 0 {
		t.Fatal(stats)
	}
	expectEmpty(t, n.Client)
}

func TestRedisACKSocketLoss(t *testing.T) {
	n := testutil.NewNode(t, false)
	control := NewClient(n.Client)
	q := control.Queue("default")
	task := Define[int]("test")
	for range 2 {
		if _, err := task.Enqueue(t.Context(), control, 42); err != nil {
			t.Fatal(err)
		}
	}
	// Warm the ACK script so the dropped reply cannot be NOSCRIPT.
	ack(t, q.store, mustClaim(t, q.store, time.Minute))
	var armed atomic.Bool
	lost := make(chan struct{})
	pool := lossPool(t, n, &armed, lost)
	w, stop, done := serveFaultJob(t, pool, 3*time.Second, func(context.Context, Job[int]) error {
		armed.Store(true)
		return nil
	})
	select {
	case <-lost:
	case <-time.After(3 * time.Second):
		t.Fatal("no response intercepted")
	}
	stop()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if st := w.Stats(); st.Claims != 1 || st.StorageRetries == 0 || st.Unconfirmed != 0 || st.ReceiptHits != 1 || st.Confirmed != 1 || st.SubmissionAttempts < 2 {
		t.Fatal(st)
	}
	expectEmpty(t, n.Client)
}

// Cut only the old worker's actual Redis connection, keeping Redis and the
// replacement consumer available. Reconnect before the old code returns.
func TestLongRedisPartitionAndTakeover(t *testing.T) {
	n := testutil.NewNode(t, false)
	ctx := t.Context()
	q := NewClient(n.Client).Queue("default")
	id, err := Define[int]("test").Enqueue(ctx, q, 1)
	if err != nil {
		t.Fatal(err)
	}
	var offline atomic.Bool
	pool := faultPool(t, n, func(o *redis.Options) {
		o.Dialer = func(ctx context.Context, network, addr string) (net.Conn, error) {
			if offline.Load() {
				return nil, io.ErrClosedPipe
			}
			return (&net.Dialer{}).DialContext(ctx, network, addr)
		}
	})
	connID, err := pool.ClientID(ctx).Result()
	if err != nil {
		t.Fatal(err)
	}
	entered, release := make(chan struct{}), make(chan struct{})
	lost := make(chan error, 1)
	w, stop, done := serveFaultJob(t, pool, 450*time.Millisecond, func(ctx context.Context, j Job[int]) error {
		close(entered)
		<-ctx.Done()
		lost <- context.Cause(ctx)
		<-release
		return nil
	})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("not started")
	}
	offline.Store(true)
	if killed, err := n.Client.Do(ctx, "CLIENT", "KILL", "ID", connID).Int(); err != nil || killed != 1 {
		t.Fatal(killed, err)
	}
	select {
	case cause := <-lost:
		if !errors.Is(cause, protocol.ErrLeaseLost) {
			t.Fatal(cause)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("stale worker did not cancel")
	}
	eventually(t, 2*time.Second, "Redis expiry", func() bool { return snapshot(t, q).ExpiredLeases == 1 })
	next := mustClaim(t, q.store, time.Minute)
	if next.ID != id || next.Recoveries != 1 {
		t.Fatal(next)
	}
	if attempt, err := q.store.Start(ctx, next.Credential); err != nil || attempt != 2 {
		t.Fatal(attempt, err)
	}
	offline.Store(false)
	// The pool backs off failed dials independently of the worker.
	eventually(t, 3*time.Second, "old pool to reconnect", func() bool { return pool.Ping(ctx).Err() == nil })
	stop()
	unblock()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if st := w.Stats(); st.LeaseLosses != 1 || st.SubmissionAttempts != 0 || st.StorageRetries == 0 {
		t.Fatal(st)
	}
	if _, err := q.store.Settle(ctx, next.Credential, protocol.Settlement{Action: protocol.Ack}); err != nil {
		t.Fatal(err)
	}
	expectEmpty(t, n.Client)
}

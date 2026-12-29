package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/haonox/gantry/internal/protocol"
)

// Virtual time and explicit barriers let us delay individual Redis operations
// without making assertions about scheduler speed.
type runtimeStore struct {
	Store
	jobs        int
	polls       int
	renew       func([]protocol.Credential) ([]bool, error)
	submit      func(protocol.Settlement) error
	pollFailure error
}

func (s *runtimeStore) Poll(ctx context.Context, lease time.Duration, _ protocol.DeadRetention, _ int) (protocol.Poll, error) {
	s.polls++
	if s.pollFailure != nil {
		err := s.pollFailure
		s.pollFailure = nil
		return protocol.Poll{}, err
	}
	if s.jobs == 0 {
		return protocol.Poll{Wait: -1}, nil
	}
	s.jobs--
	return protocol.Poll{Deliveries: []*protocol.Delivery{{
		Credential: protocol.Credential{ID: fmt.Sprint(s.polls), Token: fmt.Sprint(s.polls), Generation: 1},
		Timeout:    time.Minute, SafeUntil: protocol.SafeDeadline(time.Now(), lease),
	}}}, nil
}
func (s *runtimeStore) Revoked(context.Context, protocol.Credential) (bool, error) {
	return false, nil
}
func (s *runtimeStore) Start(context.Context, protocol.Credential) (int, error) { return 1, nil }
func (s *runtimeStore) RenewBatch(_ context.Context, b []protocol.Credential, _ time.Duration) ([]bool, error) {
	if s.renew != nil {
		return s.renew(b)
	}
	ok := make([]bool, len(b))
	for i := range ok {
		ok[i] = true
	}
	return ok, nil
}
func (s *runtimeStore) Settle(_ context.Context, _ protocol.Credential, out protocol.Settlement) (protocol.Receipt, error) {
	if s.submit != nil {
		return protocol.Receipt{}, s.submit(out)
	}
	return protocol.Receipt{}, nil
}

func runtimeOptions(n int) Options {
	return Options{Concurrency: n, Lease: 3 * time.Second, MaxPollInterval: time.Second, Runtime: &Runtime{}, Logger: slog.New(slog.DiscardHandler)}
}
func prepareHandler(invoke Invoke) Prepare {
	return func(*protocol.Delivery) (Invoke, error) { return invoke, nil }
}

func TestBlockedRenewalAndLateReply(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, stop := context.WithCancel(t.Context())
		defer stop()
		unblock := make(chan struct{})
		s := &runtimeStore{jobs: 1, renew: func([]protocol.Credential) ([]bool, error) {
			<-unblock
			return []bool{true}, nil
		}, submit: func(protocol.Settlement) error { t.Error("stale write"); return nil }}
		opts := runtimeOptions(1)
		done := make(chan error, 1)
		canceled := make(chan error, 1)
		go func() {
			done <- Run(ctx, s, opts, prepareHandler(func(ctx context.Context, _ int) error {
				<-ctx.Done()
				canceled <- context.Cause(ctx)
				return nil
			}))
		}()
		synctest.Wait()
		time.Sleep(2800 * time.Millisecond)
		synctest.Wait()
		select {
		case cause := <-canceled:
			if !errors.Is(cause, protocol.ErrLeaseLost) {
				t.Fatal(cause)
			}
		default:
			t.Fatal("blocked renewal delayed cancellation")
		}
		stop()
		close(unblock)
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if stats := opts.Runtime.Snapshot(); stats.Renewals != 0 || stats.LeaseLosses != 1 {
			t.Fatal(stats)
		}
	})
}

func TestBatchRenewalAndPartialLoss(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, stop := context.WithCancel(t.Context())
		defer stop()
		const n = protocol.MaxRenewBatch + 1
		opts := runtimeOptions(n)
		release := make(chan struct{})
		calls := 0
		s := &runtimeStore{jobs: n, renew: func(b []protocol.Credential) ([]bool, error) {
			calls++
			if len(b) > protocol.MaxRenewBatch {
				t.Error("oversized batch")
			}
			result := make([]bool, len(b))
			for i, c := range b {
				result[i] = c.ID != "1"
			}
			return result, nil
		}}
		done := make(chan error, 1)
		go func() {
			done <- Run(ctx, s, opts, prepareHandler(func(ctx context.Context, _ int) error {
				select {
				case <-ctx.Done():
				case <-release:
				}
				return nil
			}))
		}()
		synctest.Wait()
		time.Sleep(time.Second)
		synctest.Wait()
		if stats := opts.Runtime.Snapshot(); stats.Renewals != n-1 || stats.Executing != n-1 || stats.LeaseLosses != 1 || calls != 2 {
			t.Errorf("%+v calls=%d", stats, calls)
		}
		stop()
		close(release)
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	})
}

func TestTransportRecovery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, stop := context.WithCancel(t.Context())
		defer stop()
		unavailable := errors.Join(protocol.ErrUnknown, protocol.ErrUnavailable)
		opts := runtimeOptions(1)
		calls, renewals, settles := 0, 0, 0
		started := time.Now()
		s := &runtimeStore{jobs: 1, pollFailure: unavailable,
			renew: func([]protocol.Credential) ([]bool, error) {
				renewals++
				if renewals == 1 {
					return nil, unavailable
				}
				return []bool{true}, nil
			},
			submit: func(out protocol.Settlement) error {
				settles++
				if out.Action != protocol.Ack {
					t.Error(out)
				}
				if settles < 5 {
					return unavailable
				}
				stop()
				return nil
			}}
		done := make(chan error, 1)
		go func() {
			done <- Run(ctx, s, opts, prepareHandler(func(ctx context.Context, _ int) error {
				calls++
				if time.Since(started) < opts.Lease {
					t.Error("uncertain claim released early")
				}
				time.Sleep(4 * time.Second)
				return ctx.Err()
			}))
		}()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if stats := opts.Runtime.Snapshot(); stats.StorageRetries != 6 || stats.Renewals < 2 || calls != 1 || settles != 5 {
			t.Fatal(stats, calls, settles)
		}
	})
}

func TestSlotHeldUntilSettlement(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, stop := context.WithCancel(t.Context())
		defer stop()
		opts := runtimeOptions(1)
		blocked := make(chan struct{})
		s := &runtimeStore{jobs: 2, submit: func(protocol.Settlement) error { <-blocked; return nil }}
		done := make(chan error, 1)
		go func() {
			done <- Run(ctx, s, opts, prepareHandler(func(context.Context, int) error { return nil }))
		}()
		synctest.Wait()
		if stats := opts.Runtime.Snapshot(); stats.Reserved != 1 || stats.Settling != 1 || stats.InFlight != 1 || stats.Executing != 0 || s.polls != 1 {
			t.Error(stats, s.polls)
		}
		stop()
		close(blocked)
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	})
}

type slowLogger struct {
	slog.Handler
	blocked chan struct{}
	seen    atomic.Int64
}

func (l *slowLogger) Handle(ctx context.Context, r slog.Record) error {
	l.seen.Add(1)
	<-l.blocked
	return nil
}

func TestSlowLoggerNeverStallsExecution(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logger := &slowLogger{Handler: slog.Default().Handler(), blocked: make(chan struct{})}
		opts := runtimeOptions(1)
		opts.Logger = slog.New(logger)
		ctx, stop := context.WithCancel(t.Context())
		defer stop()
		s := &runtimeStore{jobs: 100}
		done := make(chan error, 1)
		go func() {
			done <- Run(ctx, s, opts, prepareHandler(func(context.Context, int) error { return ErrNoRetry }))
		}()
		synctest.Wait()
		if stats := opts.Runtime.Snapshot(); stats.Claims != 100 || stats.DroppedLogs == 0 || logger.seen.Load() != 1 {
			t.Error(stats)
		}
		stop()
		if err := <-done; err != nil {
			t.Error(err)
		}
		// Repeated runs cannot create more blocked log goroutines.
		for range 4 {
			again, finish := context.WithCancel(t.Context())
			go func() {
				done <- Run(again, &runtimeStore{jobs: 1}, opts, prepareHandler(func(context.Context, int) error { return ErrNoRetry }))
			}()
			synctest.Wait()
			finish()
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		}
		if logger.seen.Load() != 1 {
			t.Fatal("unbounded blocked loggers")
		}
		close(logger.blocked)
	})
}

func TestIgnoredTimeoutRetainsSlot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, stop := context.WithCancel(t.Context())
		defer stop()
		opts := runtimeOptions(1)
		unblock := make(chan struct{})
		s := &runtimeStore{jobs: 2, submit: func(out protocol.Settlement) error {
			t.Error("expired result submitted", out)
			return nil
		}}
		done := make(chan error, 1)
		go func() {
			done <- Run(ctx, s, opts, func(d *protocol.Delivery) (Invoke, error) {
				d.Timeout = time.Second / 2
				return func(context.Context, int) error { <-unblock; return nil }, nil
			})
		}()
		time.Sleep(4 * time.Second)
		synctest.Wait()
		if stats := opts.Runtime.Snapshot(); stats.InFlight != 1 || stats.Executing != 1 || stats.Claims != 1 || stats.HandlerTimeouts != 1 || stats.Renewals != 0 {
			t.Error(stats)
		}
		stop()
		close(unblock)
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	})
}

type stoppingStore struct {
	*runtimeStore
	entered, finish chan struct{}
}

func (s *stoppingStore) Poll(ctx context.Context, lease time.Duration, r protocol.DeadRetention, limit int) (protocol.Poll, error) {
	close(s.entered)
	<-s.finish // A successful Claim reply crosses the shutdown request.
	return s.runtimeStore.Poll(ctx, lease, r, limit)
}

func TestShutdownDuringClaim(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, stop := context.WithCancel(t.Context())
		defer stop()
		var action protocol.Action
		s := &stoppingStore{runtimeStore: &runtimeStore{jobs: 1, submit: func(out protocol.Settlement) error { action = out.Action; return nil }},
			entered: make(chan struct{}), finish: make(chan struct{})}
		done := make(chan error, 1)
		go func() {
			done <- Run(ctx, s, runtimeOptions(1), func(*protocol.Delivery) (Invoke, error) {
				t.Error("prepared after shutdown")
				return nil, nil
			})
		}()
		<-s.entered
		stop()
		synctest.Wait()
		close(s.finish)
		if err := <-done; err != nil || action != protocol.Release {
			t.Fatal(err, action)
		}
	})
}

type idleStore struct {
	Store
	delays []time.Duration
	stop   context.CancelFunc
	polled []time.Time
}

func (s *idleStore) Poll(context.Context, time.Duration, protocol.DeadRetention, int) (protocol.Poll, error) {
	s.polled = append(s.polled, time.Now())
	if len(s.delays) == 0 {
		s.stop()
		return protocol.Poll{Wait: -1}, nil
	}
	d := s.delays[0]
	s.delays = s.delays[1:]
	return protocol.Poll{Wait: d}, nil
}

func TestAdaptiveIdleWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, stop := context.WithCancel(t.Context())
		defer stop()
		opts := runtimeOptions(1)
		opts.MaxPollInterval = 40 * time.Millisecond
		s := &idleStore{delays: []time.Duration{-1, -1, -1, time.Millisecond, 0}, stop: stop}
		if err := Run(ctx, s, opts, nil); err != nil {
			t.Fatal(err)
		}
		if len(s.polled) != 6 {
			t.Fatal(s.polled)
		}
		for i, max := range []time.Duration{10 * time.Millisecond, 20 * time.Millisecond, 40 * time.Millisecond, time.Millisecond, 0} {
			if elapsed := s.polled[i+1].Sub(s.polled[i]); elapsed < max/2 || elapsed > max {
				t.Fatal(i, elapsed)
			}
		}
	})
}

// Package worker owns execution and scheduling. It depends only on the
// delivery protocol and never on a Redis connection or business payload type.
package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"github.com/haonox/gantry/internal/protocol"
)

type Store interface {
	Poll(context.Context, time.Duration, protocol.DeadRetention, int) (protocol.Poll, error)
	Start(context.Context, protocol.Credential) (int, error)
	Revoked(context.Context, protocol.Credential) (bool, error)
	RenewBatch(context.Context, []protocol.Credential, time.Duration) ([]bool, error)
	Settle(context.Context, protocol.Credential, protocol.Settlement) (protocol.Receipt, error)
	Lookup(context.Context, protocol.Credential, protocol.Settlement) (protocol.Receipt, error)
}

type Options struct {
	Concurrency, ClaimBatchSize   int
	Lease, MaxPollInterval        time.Duration
	DrainTimeout, ShutdownTimeout time.Duration
	DeadRetention                 protocol.DeadRetention
	Logger                        *slog.Logger
	Runtime                       *Runtime
}

type Prepare func(*protocol.Delivery) (Invoke, error)
type Invoke func(context.Context, int) error

var ErrUnknownTask = errors.New("gantry: unknown task")
var ErrNoRetry = errors.New("gantry: do not retry")
var ErrShutdownTimeout = errors.New("gantry: worker shutdown exceeded deadline")
var ErrRunning = errors.New("gantry: worker still running")

// Intake stops first. Handlers may drain while leases and settlements continue.
// The final deadline cancels live, including every storage request.
type session struct {
	intake, handlers, live context.Context
	stop, interrupt, close context.CancelFunc
	store                  Store
	opts                   Options
	leases                 leases
	recovering             atomic.Int64
	failure                chan error
	stats                  *Runtime
	logs                   chan event
}

func newSession(ctx context.Context, store Store, opts Options) *session {
	intake, stop := context.WithCancel(ctx)
	live, closeSession := context.WithCancel(context.WithoutCancel(ctx))
	handlers, interrupt := context.WithCancel(live)
	if opts.Runtime == nil {
		opts.Runtime = &Runtime{}
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	return &session{intake: intake, stop: stop, live: live, close: closeSession, handlers: handlers, interrupt: interrupt,
		store: store, opts: opts, stats: opts.Runtime, failure: make(chan error, 1), logs: make(chan event, 64)}
}

func (s *session) fail(err error) {
	select {
	case s.failure <- err:
	default:
	}
	s.stop()
}

func Run(ctx context.Context, store Store, opts Options, prepare Prepare) error {
	if opts.ShutdownTimeout == 0 {
		opts.ShutdownTimeout = 30 * time.Second
	}
	if opts.DrainTimeout == 0 {
		opts.DrainTimeout = opts.ShutdownTimeout / 3 * 2
	}
	s := newSession(ctx, store, opts)
	defer s.stop()
	defer s.close()
	if !s.stats.running.CompareAndSwap(false, true) {
		return ErrRunning
	}
	// A stuck user logger must not accumulate goroutines on repeated runs.
	if s.stats.logging.CompareAndSwap(false, true) {
		go s.logLoop(s.opts.Logger)
	} else {
		s.logs = nil
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer s.stats.running.Store(false)
		renewDone := make(chan struct{})
		go func() { defer close(renewDone); s.renewLoop() }()
		s.dispatch(prepare)
		s.close()
		<-renewDone
	}()
	<-s.intake.Done()
	drain := time.NewTimer(opts.DrainTimeout)
	defer drain.Stop()
	hard := time.NewTimer(opts.ShutdownTimeout)
	defer hard.Stop()
	var result error
	select {
	case <-done:
	case <-drain.C:
		s.interrupt()
		select {
		case <-done:
		case <-hard.C:
			s.close()
			result = ErrShutdownTimeout
		}
	}
	select {
	case err := <-s.failure:
		return errors.Join(result, err)
	default:
		return result
	}
}

func (s *session) dispatch(prepare Prepare) {
	var wg sync.WaitGroup
	defer wg.Wait()
	slots := make(chan struct{}, s.opts.Concurrency)
	release := func(n int) {
		if n == 0 {
			return
		}
		s.stats.reserved.Add(-int64(n))
		for range n {
			<-slots
		}
	}
	initial := min(10*time.Millisecond, s.opts.MaxPollInterval)
	idle := initial
	backoff := 10 * time.Millisecond
	nearLimit := false
	for s.intake.Err() == nil {
		select {
		case <-s.intake.Done():
			return
		case slots <- struct{}{}:
		}
		// Only the dispatcher reserves slots. Other goroutines can only
		// return capacity. Never wait for extra work to fill a batch.
		reserved := 1
		for reserved < s.opts.ClaimBatchSize && len(slots) < cap(slots) {
			slots <- struct{}{}
			reserved++
		}
		s.stats.reserved.Add(int64(reserved))
		if s.intake.Err() != nil {
			release(reserved)
			return
		}
		if s.recovering.Load() > 0 {
			release(reserved)
			wait(s.intake, initial)
			continue
		}
		ctx, cancel := context.WithTimeout(s.intake, min(s.opts.Lease, 5*time.Second))
		poll, err := s.store.Poll(ctx, s.opts.Lease, s.opts.DeadRetention, reserved)
		cancel()
		if err != nil {
			if s.intake.Err() != nil {
				release(reserved)
				return
			}
			if !temporary(err) {
				release(reserved)
				s.fail(fmt.Errorf("claim: %w", err))
				return
			}
			s.stats.retries.Add(1)
			if backoff == 10*time.Millisecond {
				s.warn("claim interrupted")
			}
			// The request may have taken the whole batch. Keep its capacity reserved
			// through a full lease, even if the connection returns early.
			if errors.Is(err, protocol.ErrUnknown) || errors.Is(err, context.DeadlineExceeded) {
				wg.Go(func() { wait(s.intake, s.opts.Lease); release(reserved) })
			} else {
				release(reserved)
			}
			wait(s.intake, jitter(backoff))
			backoff = min(time.Second, backoff*2)
			continue
		}
		backoff = 10 * time.Millisecond
		s.stats.removed.Add(uint64(poll.Removed))
		if limit := s.opts.DeadRetention.MaxJobs; limit > 0 {
			high := poll.DeadCount >= int64(limit-limit/5)
			if high && !nearLimit {
				s.warn("dead queue near retention limit", "count", poll.DeadCount, "limit", limit)
			}
			nearLimit = high
		}
		n := len(poll.Deliveries)
		if n > reserved {
			release(reserved)
			s.fail(fmt.Errorf("%w: oversized delivery batch", protocol.ErrProtocol))
			return
		}
		release(reserved - n)
		if n == 0 {
			s.stats.empty.Add(1)
			pause := jitter(idle)
			if poll.Wait >= 0 {
				pause = min(pause, poll.Wait)
			}
			wait(s.intake, pause)
			idle += min(idle, s.opts.MaxPollInterval-idle)
			continue
		}
		idle = initial
		s.stats.claims.Add(uint64(n))
		s.stats.inflight.Add(int64(n))
		for _, d := range poll.Deliveries {
			leaseCtx, cancelLease := context.WithCancelCause(s.live)
			g := s.leases.track(d, cancelLease)
			wg.Go(func() {
				defer func() { s.stats.inflight.Add(-1); release(1) }()
				defer cancelLease(nil)
				err := s.handle(leaseCtx, d, g, prepare)
				if err == nil {
					return
				}
				if errors.Is(err, protocol.ErrLeaseLost) {
					s.stats.losses.Add(1)
				}
				if errors.Is(err, protocol.ErrUnknown) {
					s.stats.unknown.Add(1)
				}
				s.warn("delivery ended without confirmation", "task", d.Task, "id", d.ID, "generation", d.Generation)
				if errors.Is(err, protocol.ErrProtocol) || errors.Is(err, protocol.ErrConflict) ||
					(errors.Is(err, protocol.ErrUnknown) && !errors.Is(err, protocol.ErrUnavailable)) {
					s.fail(fmt.Errorf("delivery %s: %w", d.ID, err))
				}
			})
		}
	}
}

func jitter(limit time.Duration) time.Duration { return limit/2 + rand.N(limit/2) }
func wait(ctx context.Context, d time.Duration) {
	if d <= 0 {
		return
	}
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}

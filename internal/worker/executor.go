package worker

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/haonox/gantry/internal/protocol"
)

// Execute exercises the same execution path for a single preclaimed delivery.
func Execute(parent context.Context, store Store, d *protocol.Delivery, opts Options, prepare Prepare) error {
	s := newSession(parent, store, opts)
	defer s.stop()
	defer s.close()
	go s.renewLoop()
	ctx, cancel := context.WithCancelCause(s.live)
	defer cancel(nil)
	return s.handle(ctx, d, s.leases.track(d, cancel), prepare)
}

var errRevoked = errors.New("gantry: lease revoked by cancellation")

func (s *session) handle(ctx context.Context, d *protocol.Delivery, g *guard, prepare Prepare) error {
	err := s.process(ctx, d, g, prepare)
	// Cancellation can race renewal, Start, or a pre-Start settlement.
	// Never infer it from a missing job or a lost lease alone.
	if err != nil && (errors.Is(err, errRevoked) || s.confirmRevocation(d.Credential, err)) {
		s.stats.canceled.Add(1)
		return nil
	}
	return err
}

func (s *session) confirmRevocation(c protocol.Credential, err error) bool {
	if s.live.Err() != nil || errors.Is(err, protocol.ErrProtocol) || errors.Is(err, protocol.ErrConflict) {
		return false
	}
	if !errors.Is(err, protocol.ErrLeaseLost) && !errors.Is(err, protocol.ErrUnknown) {
		return false
	}
	check, cancel := context.WithTimeout(s.live, time.Second)
	defer cancel()
	revoked, checkErr := s.store.Revoked(check, c)
	return checkErr == nil && revoked
}

func (s *session) process(ctx context.Context, d *protocol.Delivery, g *guard, prepare Prepare) error {
	defer g.stop()
	if !time.Now().Before(d.SafeUntil) {
		return protocol.ErrLeaseLost
	}
	out, err := s.execute(ctx, d, prepare, g)
	// Freeze the last confirmed budget. A late renewal cannot reopen it.
	g.stop()
	if err != nil {
		return err
	}
	if cause := context.Cause(ctx); cause != nil {
		return cause
	}
	if !time.Now().Before(g.deadline()) {
		return protocol.ErrLeaseLost
	}
	return s.settle(d.Credential, out, g.deadline())
}

func (s *session) execute(ctx context.Context, d *protocol.Delivery, prepare Prepare, lease *guard) (out protocol.Settlement, err error) {
	if ctx.Err() != nil || s.intake.Err() != nil {
		return protocol.Settlement{Action: protocol.Release}, nil
	}
	invoke, err := decode(prepare, d)
	if ctx.Err() != nil || s.intake.Err() != nil {
		return protocol.Settlement{Action: protocol.Release}, nil
	}
	if errors.Is(err, ErrUnknownTask) {
		return protocol.Settlement{Action: protocol.Defer, Delay: 5 * time.Second, Reason: "UnknownTask"}, nil
	}
	if err != nil {
		return protocol.Settlement{Action: protocol.Archive, Reason: summary(fmt.Errorf("InvalidPayload: %w", err))}, nil
	}

	// Do not retry the handler. Only the Start request can be repeated.
	startCtx, finish := context.WithDeadline(ctx, lease.deadline())
	attempt, err := retryRequest(startCtx, s, func(req context.Context) (int, error) { return s.store.Start(req, d.Credential) })
	finish()
	if err != nil {
		return out, fmt.Errorf("start: %w", err)
	}
	if !time.Now().Before(lease.deadline()) {
		return out, protocol.ErrLeaseLost
	}
	run, cancel := context.WithTimeout(ctx, d.Timeout)
	defer cancel()
	stopInterrupt := context.AfterFunc(s.handlers, cancel)
	defer stopInterrupt()
	if s.handlers.Err() != nil {
		cancel()
	}
	// A handler ignoring its deadline must not hold a lease indefinitely.
	recordTimeout := sync.OnceFunc(func() { s.stats.timeouts.Add(1) })
	stopOnTimeout := context.AfterFunc(run, func() {
		if errors.Is(run.Err(), context.DeadlineExceeded) {
			recordTimeout()
		}
		lease.stop()
	})
	defer stopOnTimeout()
	err = run.Err()
	if err == nil {
		s.stats.executing.Add(1)
		started := time.Now()
		err = call(run, invoke, attempt)
		s.stats.handlerNanos.Add(time.Since(started).Nanoseconds())
		s.stats.executing.Add(-1)
	}
	if errors.Is(run.Err(), context.DeadlineExceeded) {
		recordTimeout()
		err = context.DeadlineExceeded
	} else if err == nil && run.Err() != nil {
		err = run.Err()
	}
	if err == nil {
		return protocol.Settlement{Action: protocol.Ack}, nil
	}
	kind := "retryable"
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		kind = "timeout"
	case errors.Is(err, context.Canceled):
		kind = "canceled"
	case errors.Is(err, ErrNoRetry):
		kind = "permanent"
	}
	s.warn("job failed", "kind", kind, "task", d.Task, "id", d.ID, "generation", d.Generation, "attempt", attempt)
	if errors.Is(err, ErrNoRetry) {
		return protocol.Settlement{Action: protocol.Archive, Reason: summary(err)}, nil
	}
	ceiling := min(time.Second<<min(attempt, 12), time.Hour)
	return protocol.Settlement{Action: protocol.Retry, Delay: ceiling/2 + rand.N(ceiling/2), Reason: summary(err)}, nil
}

func summary(err error) string {
	text := err.Error()
	return text[:min(len(text), 4096)]
}

func decode(prepare Prepare, d *protocol.Delivery) (invoke Invoke, err error) {
	defer func() {
		if recover() != nil {
			err = errors.New("decode payload: panic")
		}
	}()
	return prepare(d)
}

func call(ctx context.Context, invoke Invoke, n int) (err error) {
	defer func() {
		if v := recover(); v != nil {
			err = fmt.Errorf("handler panic: %v", v)
		}
	}()
	return invoke(ctx, n)
}

// The delivery token and entire outcome stay fixed across retries. A lost
// response is never a reason to run user code again.
func (s *session) settle(c protocol.Credential, out protocol.Settlement, until time.Time) error {
	started := time.Now()
	s.stats.settling.Add(1)
	defer func() { s.stats.settleNanos.Add(time.Since(started).Nanoseconds()); s.stats.settling.Add(-1) }()
	ctx, cancel := context.WithDeadline(s.live, until)
	defer cancel()
	receipt, err := retryRequest(ctx, s, func(req context.Context) (protocol.Receipt, error) {
		s.stats.submitted.Add(1)
		r, err := s.store.Settle(req, c, out)
		// A canceled job has no body. Resolve a missing pre-Start result
		// before retrying a release, deferral or invalid-payload archive.
		if errors.Is(err, protocol.ErrUnknown) && (out.Action == protocol.Release ||
			out.Action == protocol.Defer || out.Action == protocol.Archive) {
			if revoked, checkErr := s.store.Revoked(req, c); checkErr == nil && revoked {
				return r, errRevoked
			}
		}
		return r, err
	})
	if errors.Is(err, errRevoked) {
		return errRevoked
	}
	if err == nil {
		s.stats.settled.Add(1)
		if receipt.Duplicate {
			s.stats.receipts.Add(1)
		}
		return nil
	}
	if !errors.Is(err, protocol.ErrUnknown) && !errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	// Past the safe write deadline, only read existing evidence.
	if s.live.Err() != nil {
		return errors.Join(protocol.ErrUnknown, err)
	}
	check, stop := context.WithTimeout(s.live, time.Second)
	defer stop()
	if _, lookupErr := s.store.Lookup(check, c, out); lookupErr != nil {
		return fmt.Errorf("settlement unconfirmed: %w", errors.Join(protocol.ErrUnknown, err, lookupErr))
	}
	s.stats.settled.Add(1)
	s.stats.receipts.Add(1)
	return nil
}

// Ambiguous protocol results get at most three attempts. Transport failures
// can recover until the confirmed deadline. Never replay user code.
func retryRequest[T any](ctx context.Context, s *session, request func(context.Context) (T, error)) (T, error) {
	var result T
	var prior error
	backoff := 5 * time.Millisecond
	for i := 1; ; i++ {
		if ctx.Err() != nil {
			return result, errors.Join(prior, context.Cause(ctx))
		}
		req, cancel := context.WithTimeout(ctx, time.Second)
		value, err := request(req)
		cancel()
		if err == nil {
			return value, nil
		}
		if !temporary(err) {
			return result, errors.Join(prior, err)
		}
		if !errors.Is(err, protocol.ErrUnavailable) && i >= 3 {
			return result, err
		}
		if prior == nil {
			s.recovering.Add(1)
			defer s.recovering.Add(-1)
		}
		if !errors.Is(prior, protocol.ErrUnknown) {
			prior = err
		}
		s.stats.retries.Add(1)
		wait(ctx, jitter(backoff))
		backoff = min(500*time.Millisecond, backoff*2)
	}
}

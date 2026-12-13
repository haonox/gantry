package worker

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/haonox/gantry/internal/protocol"
)

// Execute holds one slot through preparation, execution and bounded settlement.
func Execute(parent context.Context, s Store, d *protocol.Delivery, opts Options, prepare Prepare) error {
	if !time.Now().Before(d.SafeUntil) {
		return protocol.ErrLeaseLost
	}
	ctx, cancel := context.WithCancelCause(parent)
	defer cancel(nil)
	guard := watch(ctx, cancel, s, d, opts.Lease)
	defer guard.stop()

	out, err := execute(ctx, s, d, opts, prepare, guard)
	guard.stop()
	if err != nil {
		return err
	}
	if cause := context.Cause(ctx); cause != nil && (parent.Err() == nil || errors.Is(cause, protocol.ErrLeaseLost)) {
		return cause
	}
	return settle(context.WithoutCancel(parent), s, d.Credential, out, guard.deadline())
}

func execute(ctx context.Context, s Store, d *protocol.Delivery, opts Options, prepare Prepare, lease *guard) (out protocol.Settlement, err error) {
	if ctx.Err() != nil {
		return protocol.Settlement{Action: protocol.Release}, nil
	}
	invoke, err := decode(prepare, d)
	if ctx.Err() != nil {
		return protocol.Settlement{Action: protocol.Release}, nil
	}
	if errors.Is(err, ErrUnknownTask) {
		return protocol.Settlement{Action: protocol.Defer, Delay: 5 * time.Second, Reason: "UnknownTask"}, nil
	}
	if err != nil {
		return protocol.Settlement{Action: protocol.Archive, Reason: summary(fmt.Errorf("InvalidPayload: %w", err))}, nil
	}

	// Do not retry the handler. Only the Start request can be repeated.
	attempt, err := retryRequest(ctx, func(req context.Context) (int, error) { return s.Start(req, d.Credential) })
	if err != nil {
		return out, fmt.Errorf("start: %w", err)
	}
	if !time.Now().Before(lease.deadline()) {
		return out, protocol.ErrLeaseLost
	}
	run, cancel := context.WithTimeout(ctx, d.Timeout)
	defer cancel()
	// A handler ignoring its deadline must not hold a lease indefinitely.
	stopOnTimeout := context.AfterFunc(run, lease.stop)
	defer stopOnTimeout()
	err = run.Err()
	if err == nil {
		err = call(run, invoke, attempt)
	}
	if errors.Is(run.Err(), context.DeadlineExceeded) {
		err = context.DeadlineExceeded
	}
	if err == nil {
		return protocol.Settlement{Action: protocol.Ack}, nil
	}
	opts.Logger.Warn("job failed", "id", d.ID, "generation", d.Generation, "attempt", attempt)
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
func settle(parent context.Context, s Store, c protocol.Credential, out protocol.Settlement, until time.Time) error {
	ctx, cancel := context.WithDeadline(parent, until)
	defer cancel()
	_, err := retryRequest(ctx, func(req context.Context) (protocol.Receipt, error) { return s.Settle(req, c, out) })
	if !errors.Is(err, protocol.ErrUnknown) && !errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	// Past the safe write deadline, only read existing evidence.
	check, stop := context.WithTimeout(parent, time.Second)
	defer stop()
	if _, lookupErr := s.Lookup(check, c, out); lookupErr != nil {
		return fmt.Errorf("settlement unconfirmed: %w", errors.Join(protocol.ErrUnknown, err, lookupErr))
	}
	return nil
}

func retryRequest[T any](ctx context.Context, request func(context.Context) (T, error)) (T, error) {
	var result T
	var err error
	for i := 0; i < 3; i++ {
		if ctx.Err() != nil {
			return result, errors.Join(err, context.Cause(ctx))
		}
		req, cancel := context.WithTimeout(ctx, time.Second)
		prior := err
		result, err = request(req)
		cancel()
		if err != nil && prior != nil && !errors.Is(err, protocol.ErrUnknown) {
			return result, errors.Join(prior, err)
		}
		if !errors.Is(err, protocol.ErrUnknown) || i == 2 {
			break
		}
		select {
		case <-ctx.Done():
			return result, errors.Join(err, context.Cause(ctx))
		case <-time.After(5 * time.Millisecond << i):
		}
	}
	return result, err
}

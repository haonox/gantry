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
	"time"

	"github.com/haonox/gantry/internal/protocol"
)

type Store interface {
	Claim(context.Context, time.Duration) (*protocol.Delivery, error)
	Start(context.Context, protocol.Credential) (int, error)
	Renew(context.Context, protocol.Credential, time.Duration) error
	Settle(context.Context, protocol.Credential, protocol.Settlement) (protocol.Receipt, error)
	Lookup(context.Context, protocol.Credential, protocol.Settlement) (protocol.Receipt, error)
}

type Options struct {
	Concurrency            int
	Lease, MaxPollInterval time.Duration
	Logger                 *slog.Logger
}

// Prepare decodes before Start. Invoke is called only after an authorized Start.
type Prepare func(*protocol.Delivery) (Invoke, error)
type Invoke func(context.Context, int) error

var ErrUnknownTask = errors.New("gantry: unknown task")
var ErrNoRetry = errors.New("gantry: do not retry")

// Run stops intake on uncertain or incompatible writes. Other deliveries
// continue with their own leases while the caller receives the first error.
func Run(ctx context.Context, s Store, opts Options, prepare Prepare) (result error) {
	intake, stop := context.WithCancel(ctx)
	defer stop()
	var first sync.Once
	var failure error
	slots := make(chan struct{}, opts.Concurrency)
	var wg sync.WaitGroup
	defer func() {
		wg.Wait()
		if failure != nil {
			result = errors.Join(result, failure)
		}
	}()
	initial := min(10*time.Millisecond, opts.MaxPollInterval)
	wait := initial
	for intake.Err() == nil {
		select {
		case <-intake.Done():
			return nil
		case slots <- struct{}{}:
		}
		if intake.Err() != nil {
			return nil
		}
		claim, cancel := context.WithTimeout(intake, min(opts.Lease, 5*time.Second))
		d, err := s.Claim(claim, opts.Lease)
		cancel()
		if err != nil {
			if intake.Err() != nil {
				return nil
			}
			return fmt.Errorf("claim: %w", err)
		}
		if d == nil {
			<-slots
			select {
			case <-intake.Done():
				return nil
			case <-time.After(wait/2 + rand.N(wait/2)):
			}
			wait += min(wait, opts.MaxPollInterval-wait)
			continue
		}
		wait = initial
		wg.Go(func() {
			defer func() { <-slots }()
			if err := Execute(ctx, s, d, opts, prepare); err != nil {
				opts.Logger.Error("delivery ended without confirmation", "id", d.ID, "generation", d.Generation, "error", err)
				if errors.Is(err, protocol.ErrUnknown) || errors.Is(err, protocol.ErrProtocol) || errors.Is(err, protocol.ErrConflict) {
					first.Do(func() {
						failure = fmt.Errorf("delivery %s: %w", d.ID, err)
						stop()
					})
				}
			}
		})
	}
	return nil
}

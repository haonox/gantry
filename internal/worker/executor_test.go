package worker_test

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/haonox/gantry/internal/protocol"
	"github.com/haonox/gantry/internal/redisstore"
	"github.com/haonox/gantry/internal/testutil"
	"github.com/haonox/gantry/internal/worker"
)

// Lose replies after the actual transition. Count calls independently of
// Redis to prove the worker never enters the handler twice.
type faulty struct {
	*redisstore.Store
	starts, settles, lookups int
	loseStarts, loseSettles  int
	first                    protocol.Settlement
}

func (s *faulty) Start(ctx context.Context, c protocol.Credential) (int, error) {
	s.starts++
	n, err := s.Store.Start(ctx, c)
	if err == nil && s.starts <= s.loseStarts {
		return 0, protocol.ErrUnknown
	}
	return n, err
}
func (s *faulty) Settle(ctx context.Context, c protocol.Credential, out protocol.Settlement) (protocol.Receipt, error) {
	s.settles++
	if s.settles == 1 {
		s.first = out
	} else if out != s.first {
		return protocol.Receipt{}, errors.New("changed result")
	}
	r, err := s.Store.Settle(ctx, c, out)
	if err == nil && s.settles <= s.loseSettles {
		return protocol.Receipt{}, protocol.ErrUnknown
	}
	return r, err
}
func (s *faulty) Lookup(ctx context.Context, c protocol.Credential, out protocol.Settlement) (protocol.Receipt, error) {
	s.lookups++
	return s.Store.Lookup(ctx, c, out)
}

func setup(t *testing.T) (*faulty, *protocol.Delivery, worker.Options) {
	t.Helper()
	s := &faulty{Store: redisstore.New(testutil.Redis(t), "default", "test")}
	if _, err := s.Enqueue(t.Context(), protocol.Message{Task: "test", Timeout: time.Second, ID: "job", Payload: []byte("42"), MaxAttempts: 2}); err != nil {
		t.Fatal(err)
	}
	opts := worker.Options{Lease: time.Second, Logger: slog.Default()}
	d, err := s.Claim(t.Context(), opts.Lease)
	if err != nil || d == nil {
		t.Fatal(d, err)
	}
	return s, d, opts
}

func TestLostReplies(t *testing.T) {
	for _, tc := range []struct {
		name                                    string
		lostStarts, lostSettles, calls, lookups int
		retry                                   bool
	}{
		{"start-and-ack", 1, 1, 1, 0, false},
		{"retry", 0, 1, 1, 0, true},
		{"read-only-confirmation", 0, 3, 1, 1, false},
		{"no-confirmed-start", 3, 0, 0, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, d, opts := setup(t)
			s.loseStarts = tc.lostStarts
			s.loseSettles = tc.lostSettles
			calls := 0
			err := worker.Execute(t.Context(), s, d, opts, func(*protocol.Delivery) (worker.Invoke, error) {
				return func(ctx context.Context, attempt int) error {
					calls++
					if attempt != 1 {
						t.Fatalf("duplicate grant: attempt=%d", attempt)
					}
					if tc.retry {
						return errors.New("temporary")
					}
					return nil
				}, nil
			})
			if tc.calls == 0 {
				if !errors.Is(err, protocol.ErrUnknown) || s.settles != 0 {
					t.Fatal(err, s.settles)
				}
			} else if err != nil {
				t.Fatal(err)
			}
			if calls != tc.calls || s.lookups != tc.lookups || s.starts != min(3, tc.lostStarts+1) || s.settles != tc.calls*min(3, tc.lostSettles+1) {
				t.Fatalf("calls=%d lookups=%d starts=%d settles=%d", calls, s.lookups, s.starts, s.settles)
			}
		})
	}
}

func TestCancelBeforeStart(t *testing.T) {
	s, d, opts := setup(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	err := worker.Execute(ctx, s, d, opts, func(*protocol.Delivery) (worker.Invoke, error) {
		t.Fatal("prepared after cancellation")
		return nil, nil
	})
	if err != nil || s.starts != 0 || s.first.Action != protocol.Release {
		t.Fatal(err, s.starts, s.first)
	}
	next, err := s.Claim(t.Context(), opts.Lease)
	if err != nil || next == nil {
		t.Fatal(next, err)
	}
	if n, err := s.Start(t.Context(), next.Credential); n != 1 || err != nil {
		t.Fatal(n, err)
	}
}

func TestExpiredDeliveryNeverRuns(t *testing.T) {
	s, d, opts := setup(t)
	d.SafeUntil = time.Now().Add(-time.Second)
	err := worker.Execute(t.Context(), s, d, opts, nil)
	if !errors.Is(err, protocol.ErrLeaseLost) || s.starts != 0 || s.settles != 0 {
		t.Fatal(err)
	}
}

func TestRunReturnsUnconfirmedStart(t *testing.T) {
	s, d, opts := setup(t)
	if _, err := s.Store.Settle(t.Context(), d.Credential, protocol.Settlement{Action: protocol.Release}); err != nil {
		t.Fatal(err)
	}
	s.loseStarts = 3
	opts.Concurrency = 1
	opts.MaxPollInterval = time.Millisecond
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	err := worker.Run(ctx, s, opts, func(*protocol.Delivery) (worker.Invoke, error) {
		return func(context.Context, int) error { t.Error("unauthorized execution"); return nil }, nil
	})
	if !errors.Is(err, protocol.ErrUnknown) || s.starts != 3 || s.settles != 0 {
		t.Fatal(err, s.starts, s.settles)
	}
}

func TestCancelDuringPrepare(t *testing.T) {
	for _, path := range []string{"start", "defer", "archive", "release"} {
		t.Run(path, func(t *testing.T) {
			s, d, opts := setup(t)
			opts.Runtime = &worker.Runtime{}
			parent, stop := context.WithCancel(t.Context())
			defer stop()
			err := worker.Execute(parent, s, d, opts, func(*protocol.Delivery) (worker.Invoke, error) {
				if ok, err := s.Cancel(t.Context(), d.ID, d.Generation); err != nil || !ok {
					t.Fatal(ok, err)
				}
				switch path {
				case "release":
					stop()
				case "defer":
					return nil, worker.ErrUnknownTask
				case "archive":
					return nil, errors.New("bad payload")
				}
				return func(context.Context, int) error {
					t.Fatal("handler called after cancellation")
					return nil
				}, nil
			})
			stats := opts.Runtime.Snapshot()
			if err != nil || stats.Canceled != 1 || stats.Confirmed != 0 || stats.StorageRetries != 0 ||
				s.starts+s.settles != 1 || s.lookups != 0 {
				t.Fatal(err, stats, s.starts, s.settles, s.lookups)
			}
			if other, err := s.Claim(t.Context(), time.Minute); err != nil || other != nil {
				t.Fatal(other, err)
			}
		})
	}
}

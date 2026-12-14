package worker

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/haonox/gantry/internal/protocol"
)

type batchStore struct {
	*runtimeStore
	poll func(int) (protocol.Poll, error)
}

func (s *batchStore) Poll(_ context.Context, _ time.Duration, _ protocol.DeadRetention, limit int) (protocol.Poll, error) {
	return s.poll(limit)
}

func grants(opts Options, first, n int) protocol.Poll {
	var p protocol.Poll
	for i := range n {
		id := fmt.Sprint(first + i)
		p.Deliveries = append(p.Deliveries, &protocol.Delivery{
			Credential: protocol.Credential{ID: id, Generation: 1, Token: id},
			Timeout:    time.Minute, SafeUntil: protocol.SafeDeadline(time.Now(), opts.Lease),
		})
	}
	return p
}

// Return unused capacity immediately but keep every unsettled grant.
func TestBatchSlotAccounting(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, stop := context.WithCancel(t.Context())
		defer stop()
		opts := runtimeOptions(6)
		opts.ClaimBatchSize = 4
		var requests []int
		unblock := make(chan struct{})
		s := &batchStore{runtimeStore: &runtimeStore{submit: func(protocol.Settlement) error { <-unblock; return nil }},
			poll: func(n int) (protocol.Poll, error) {
				requests = append(requests, n)
				switch len(requests) {
				case 1:
					return grants(opts, 0, 3), nil
				case 2:
					return grants(opts, 3, 3), nil
				default:
					return protocol.Poll{}, protocol.ErrProtocol
				}
			}}
		done := make(chan error, 1)
		go func() { done <- Run(ctx, s, opts, prepareHandler(func(context.Context, int) error { return nil })) }()
		synctest.Wait()
		if st := opts.Runtime.Snapshot(); !slices.Equal(requests, []int{4, 3}) || st.Reserved != 6 || st.Settling != 6 || st.Claims != 6 || st.InFlight != 6 {
			t.Error(st, requests)
		}
		stop()
		close(unblock)
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if st := opts.Runtime.Snapshot(); st.Reserved != 0 || st.Confirmed != 6 || st.InFlight != 0 {
			t.Fatal(st)
		}
	})
}

func TestUnknownBatchReservesEverySlot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, stop := context.WithCancel(t.Context())
		defer stop()
		opts := runtimeOptions(4)
		opts.ClaimBatchSize = 32
		started := time.Now()
		var calls atomic.Int32
		s := &batchStore{runtimeStore: &runtimeStore{}, poll: func(limit int) (protocol.Poll, error) {
			calls.Add(1)
			if limit != 4 {
				t.Errorf("overclaimed %d", limit)
			}
			if calls.Load() == 1 {
				return protocol.Poll{}, errors.Join(protocol.ErrUnavailable, protocol.ErrUnknown)
			}
			if time.Since(started) < opts.Lease {
				t.Error("early retry")
			}
			stop()
			return protocol.Poll{Wait: -1}, nil
		}}
		done := make(chan error, 1)
		go func() { done <- Run(ctx, s, opts, nil) }()
		synctest.Wait()
		time.Sleep(opts.Lease - time.Millisecond)
		synctest.Wait()
		if st := opts.Runtime.Snapshot(); st.Reserved != 4 || st.InFlight != 0 || calls.Load() != 1 {
			t.Error(st, calls.Load())
		}
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if st := opts.Runtime.Snapshot(); calls.Load() != 2 || st.Reserved != 0 || st.StorageRetries != 1 {
			t.Fatal(st, calls.Load())
		}
	})
}

func TestBatchReplyDuringShutdown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, stop := context.WithCancel(t.Context())
		defer stop()
		opts := runtimeOptions(8)
		opts.ClaimBatchSize = 4
		var released atomic.Int32
		s := &batchStore{runtimeStore: &runtimeStore{submit: func(out protocol.Settlement) error {
			if out.Action != protocol.Release {
				t.Error(out)
			}
			released.Add(1)
			return nil
		}}, poll: func(n int) (protocol.Poll, error) {
			stop()
			return grants(opts, 0, n), nil
		}}
		if err := Run(ctx, s, opts, func(*protocol.Delivery) (Invoke, error) { t.Error("prepared during shutdown"); return nil, nil }); err != nil {
			t.Fatal(err)
		}
		if st := opts.Runtime.Snapshot(); released.Load() != 4 || st.Claims != 4 || st.Confirmed != 4 || st.Reserved != 0 {
			t.Fatal(st)
		}
	})
}

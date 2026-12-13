package worker

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/haonox/gantry/internal/protocol"
)

// A single renewal loop serves an entire queue. Each grant has its own local
// watchdog so even a hung Redis request cannot postpone cancellation.
type leases struct {
	mu     sync.Mutex
	active map[protocol.Credential]*guard
}

type guard struct {
	owner  *leases
	key    protocol.Credential
	until  time.Time
	timer  *time.Timer
	cancel context.CancelCauseFunc
}

func (l *leases) track(d *protocol.Delivery, cancel context.CancelCauseFunc) *guard {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.active == nil {
		l.active = make(map[protocol.Credential]*guard)
	}
	g := &guard{owner: l, key: d.Credential, until: d.SafeUntil, cancel: cancel}
	l.active[g.key] = g
	g.timer = time.AfterFunc(time.Until(g.until), func() {
		l.mu.Lock()
		defer l.mu.Unlock()
		if l.active[g.key] == g && !time.Now().Before(g.until) {
			g.lose()
		}
	})
	return g
}

// Called under the registry lock. A stale reply cannot resurrect this entry.
func (g *guard) lose() {
	delete(g.owner.active, g.key)
	g.timer.Stop()
	g.cancel(protocol.ErrLeaseLost)
}

func (g *guard) stop() {
	g.owner.mu.Lock()
	defer g.owner.mu.Unlock()
	if g.owner.active[g.key] == g {
		delete(g.owner.active, g.key)
	}
	g.timer.Stop()
}

func (g *guard) deadline() time.Time {
	g.owner.mu.Lock()
	defer g.owner.mu.Unlock()
	return g.until
}

func (l *leases) snapshot() []*guard {
	l.mu.Lock()
	defer l.mu.Unlock()
	groups := make([]*guard, 0, len(l.active))
	for _, g := range l.active {
		groups = append(groups, g)
	}
	slices.SortFunc(groups, func(a, b *guard) int { return a.until.Compare(b.until) })
	return groups
}

func (s *session) renewLoop() {
	every := s.opts.Lease / 3
	timer := time.NewTimer(every)
	defer timer.Stop()
	paused := false
	defer func() {
		if paused {
			s.recovering.Add(-1)
		}
	}()
	for {
		select {
		case <-s.live.Done():
			return
		case <-timer.C:
		}
		failed := false
		for entries := range slices.Chunk(s.leases.snapshot(), protocol.MaxRenewBatch) {
			if s.live.Err() != nil {
				return
			}
			err := s.renew(entries)
			if err != nil {
				if s.live.Err() != nil {
					return
				}
				if !temporary(err) {
					s.fail(err)
					return
				}
				s.stats.retries.Add(1)
				if !paused {
					s.recovering.Add(1)
					paused = true
					s.warn("renewal interrupted")
				}
				failed = true
				break
			}
		}
		if failed {
			timer.Reset(jitter(every / 2))
		} else {
			if paused {
				s.recovering.Add(-1)
				paused = false
			}
			timer.Reset(every)
		}
	}
}

func (s *session) renew(entries []*guard) error {
	batch := make([]protocol.Credential, len(entries))
	for i, g := range entries {
		batch[i] = g.key
	}
	sent := time.Now()
	ctx, cancel := context.WithTimeout(s.live, s.opts.Lease/3)
	defer cancel()
	ok, err := s.store.RenewBatch(ctx, batch, s.opts.Lease)
	if err != nil {
		return err
	}
	if len(ok) != len(batch) {
		return protocol.ErrProtocol
	}
	s.leases.mu.Lock()
	defer s.leases.mu.Unlock()
	if s.live.Err() != nil {
		return context.Cause(s.live)
	}
	next := protocol.SafeDeadline(sent, s.opts.Lease)
	for i, g := range entries {
		if s.leases.active[g.key] != g {
			continue
		}
		now := time.Now()
		if !ok[i] || !now.Before(g.until) || !now.Before(next) {
			g.lose()
		} else if next.After(g.until) {
			g.until = next
			g.timer.Reset(time.Until(next))
			s.stats.renewals.Add(1)
		}
	}
	return nil
}

func temporary(err error) bool {
	return errors.Is(err, protocol.ErrUnavailable) || errors.Is(err, protocol.ErrUnknown) || errors.Is(err, context.DeadlineExceeded)
}

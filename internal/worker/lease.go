package worker

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/haonox/gantry/internal/protocol"
)

// A local deadline remains effective even if a renewal stalls in the transport.
// Only a confirmed renewal can move it. Late replies cannot revive the grant.
type guard struct {
	mu    sync.Mutex
	until time.Time
	stop  func()
}

func (g *guard) deadline() time.Time {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.until
}

func watch(ctx context.Context, cancel context.CancelCauseFunc, s Store, d *protocol.Delivery, lease time.Duration) *guard {
	renewCtx, stop := context.WithCancel(ctx)
	g := &guard{until: d.SafeUntil}
	timer := time.AfterFunc(time.Until(g.until), func() {
		g.mu.Lock()
		defer g.mu.Unlock()
		if !time.Now().Before(g.until) {
			cancel(protocol.ErrLeaseLost)
		}
	})
	done := make(chan struct{})
	g.stop = sync.OnceFunc(func() {
		stop()
		<-done
		timer.Stop()
	})
	go func() {
		defer close(done)
		tick := time.NewTicker(lease / 3)
		defer tick.Stop()
		for {
			select {
			case <-renewCtx.Done():
				return
			case <-tick.C:
				sent := time.Now()
				req, finish := context.WithTimeout(renewCtx, lease/3)
				err := s.Renew(req, d.Credential, lease)
				finish()
				if renewCtx.Err() != nil {
					return
				}
				if errors.Is(err, protocol.ErrUnknown) {
					// The watchdog still enforces the last confirmed deadline.
					continue
				}
				if err != nil {
					cancel(err)
					return
				}
				g.mu.Lock()
				next := protocol.SafeDeadline(sent, lease)
				now := time.Now()
				if now.Before(g.until) && now.Before(next) {
					g.until = next
					timer.Reset(time.Until(next))
				} else {
					cancel(protocol.ErrLeaseLost)
				}
				g.mu.Unlock()
			}
		}
	}()
	return g
}

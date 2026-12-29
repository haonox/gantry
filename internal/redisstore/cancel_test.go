package redisstore

import (
	"errors"
	"fmt"
	"maps"
	"sync"
	"testing"
	"time"

	"github.com/haonox/gantry/internal/protocol"
	"github.com/haonox/gantry/internal/testutil"
	"github.com/redis/go-redis/v9"
)

func TestCancelReceiptLifetime(t *testing.T) {
	ctx := t.Context()
	c, s := fixture(t, 2)
	d := take(t, s)
	keys := s.cancelKeys(d.ID, d.Generation)
	receipt := keys[len(keys)-1]
	if ok, err := s.Cancel(ctx, d.ID, d.Generation); err != nil || !ok {
		t.Fatal(ok, err)
	}
	checkState(t, c, s, "", "")
	if err := s.Renew(ctx, d.Credential, time.Minute); !errors.Is(err, protocol.ErrLeaseLost) {
		t.Fatal(err)
	}
	if _, err := s.Start(ctx, d.Credential); !errors.Is(err, protocol.ErrLeaseLost) {
		t.Fatal(err)
	}
	if ok, err := s.Revoked(ctx, d.Credential); !ok || err != nil {
		t.Fatal(ok, err)
	}
	stale := d.Credential
	stale.Token += "old"
	if ok, err := s.Revoked(ctx, stale); ok || err != nil {
		t.Fatal("wrong token", ok, err)
	}
	if ttl := c.PTTL(ctx, receipt).Val(); ttl < 59*time.Second || ttl > time.Minute {
		t.Fatal(ttl)
	}
	// Shorten the TTL so a sliding window would be immediately visible.
	if err := c.PExpire(ctx, receipt, 30*time.Second).Err(); err != nil {
		t.Fatal(err)
	}
	if ok, err := s.Cancel(ctx, d.ID, d.Generation); err != nil || !ok || c.PTTL(ctx, receipt).Val() > 30*time.Second {
		t.Fatal(ok, err)
	}
	if err := c.PExpireAt(ctx, receipt, time.UnixMilli(1)).Err(); err != nil {
		t.Fatal(err)
	}
	if ok, err := s.Cancel(ctx, d.ID, d.Generation); err != nil || ok {
		t.Fatal(ok, err)
	}
	if ok, err := s.Revoked(ctx, d.Credential); ok || err != nil {
		t.Fatal(ok, err)
	}
}

func TestCancelPreservesSettlementEvidence(t *testing.T) {
	for _, action := range []protocol.Action{protocol.Release, protocol.Retry, protocol.Defer} {
		t.Run(string(action), func(t *testing.T) {
			ctx := t.Context()
			c, s := fixture(t, 2)
			d := take(t, s)
			out := protocol.Settlement{Action: action}
			if action == protocol.Retry {
				start(t, s, d, 1)
			}
			if action != protocol.Release {
				out.Delay = time.Hour
			}
			r, err := s.Settle(ctx, d.Credential, out)
			if err != nil {
				t.Fatal(err)
			}
			if ok, err := s.Cancel(ctx, d.ID, 1); !ok || err != nil {
				t.Fatal(ok, err)
			}
			if ok, err := s.Revoked(ctx, d.Credential); ok || err != nil {
				t.Fatal("already settled lease marked revoked", ok, err)
			}
			r.Duplicate = true
			if got, err := s.Settle(ctx, d.Credential, out); err != nil || got != r {
				t.Fatal(got, err)
			}
			checkState(t, c, s, "", "")
		})
	}
}

func TestCancelExpiredLease(t *testing.T) {
	ctx := t.Context()
	c, s := fixture(t, 2)
	first := take(t, s)
	start(t, s, first, 1)
	expire(t, c, s)
	if ok, err := s.Cancel(ctx, "j", 1); ok || !errors.Is(err, protocol.ErrConflict) {
		t.Fatal("expired running grant", ok, err)
	}
	next := take(t, s)
	expire(t, c, s)
	if ok, err := s.Cancel(ctx, "j", 1); err != nil || !ok {
		t.Fatal(ok, err)
	}
	if ok, err := s.Revoked(ctx, first.Credential); ok || err != nil {
		t.Fatal("earlier attempt", ok, err)
	}
	if ok, err := s.Revoked(ctx, next.Credential); !ok || err != nil {
		t.Fatal(ok, err)
	}
	if got, err := s.Claim(ctx, time.Minute); got != nil || err != nil {
		t.Fatal(got, err)
	}
}

func TestCancelRacesStart(t *testing.T) {
	ctx := t.Context()
	c := testutil.Redis(t)
	s := New(c, "test", "race")
	for i := range 50 {
		id, err := s.Enqueue(ctx, protocol.Message{ID: fmt.Sprint(i), Task: "send", Timeout: time.Minute, MaxAttempts: 1})
		if err != nil {
			t.Fatal(err)
		}
		d := take(t, s)
		var wg sync.WaitGroup
		var cancelErr, startErr error
		var ok bool
		var n int
		barrier := make(chan struct{})
		wg.Go(func() { <-barrier; ok, cancelErr = s.Cancel(ctx, id, 1) })
		wg.Go(func() { <-barrier; n, startErr = s.Start(ctx, d.Credential) })
		close(barrier)
		wg.Wait()
		switch {
		case ok && cancelErr == nil && n == 0 && errors.Is(startErr, protocol.ErrLeaseLost):
			if _, found, err := s.Inspect(ctx, id); found || err != nil {
				t.Fatal(found, err)
			}
		case !ok && errors.Is(cancelErr, protocol.ErrConflict) && n == 1 && startErr == nil:
			if _, err := s.Settle(ctx, d.Credential, protocol.Settlement{Action: protocol.Ack}); err != nil {
				t.Fatal(err)
			}
		default:
			t.Fatalf("Cancel=(%v,%v) Start=(%v,%v)", ok, cancelErr, n, startErr)
		}
	}
}

func TestCancelPreflight(t *testing.T) {
	for _, fault := range []string{"-set", "-hdel", "-zadd", "-lrem", "binding", "ready", "window"} {
		t.Run(fault, func(t *testing.T) {
			ctx := t.Context()
			c := testutil.Redis(t)
			s := New(c, "test", "orders")
			_, err := s.Enqueue(ctx, protocol.Message{ID: "j", Task: "close", Timeout: time.Minute,
				MaxAttempts: 1, IdempotencyKey: "42", DeduplicationWindow: time.Hour})
			if err != nil {
				t.Fatal(err)
			}
			switch fault {
			case "binding":
				err = c.Del(ctx, s.prefix+"bindings").Err()
			case "ready":
				err = c.LSet(ctx, s.prefix+"ready", 0, "other").Err()
			case "window":
				err = c.HSet(ctx, s.prefix+"windows", "j", "bad").Err()
			default:
				err = c.Do(ctx, "ACL", "SETUSER", "limited", "on", ">test", "~*", "+@all", fault).Err()
				limited := redis.NewClient(&redis.Options{Network: "unix", Addr: c.Options().Addr, Username: "limited", Password: "test", MaxRetries: -1})
				defer limited.Close()
				s.client = limited
			}
			if err != nil {
				t.Fatal(err)
			}
			before := snapshot(t, c)
			if ok, err := s.Cancel(ctx, "j", 1); ok || !errors.Is(err, protocol.ErrProtocol) || !maps.Equal(before, snapshot(t, c)) {
				t.Fatal(ok, err)
			}
		})
	}
}

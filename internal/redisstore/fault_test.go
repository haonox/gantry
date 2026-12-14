package redisstore

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/haonox/gantry/internal/protocol"
	"github.com/redis/go-redis/v9"
)

// Drop exactly one EVALSHA before sending or after Redis has executed it.
// Load the script first so NOSCRIPT fallback cannot bypass the fault.
type dropReply struct {
	redis.Scripter
	before bool
	seen   bool
}

func (f *dropReply) EvalSha(ctx context.Context, sha string, keys []string, args ...any) *redis.Cmd {
	if f.seen {
		return f.Scripter.EvalSha(ctx, sha, keys, args...)
	}
	f.seen = true
	if !f.before {
		cmd := f.Scripter.EvalSha(ctx, sha, keys, args...)
		if cmd.Err() != nil {
			return cmd
		}
	}
	return redis.NewCmdResult(nil, io.ErrUnexpectedEOF)
}

func TestSettlementReplay(t *testing.T) {
	cases := []struct {
		action  protocol.Action
		running bool
		state   string
	}{
		{protocol.Ack, true, ""},
		{protocol.Archive, false, "dead"},
		{protocol.Release, false, "ready"},
		{protocol.Retry, true, "retrying"},
		{protocol.Defer, false, "retrying"},
	}
	for _, tc := range cases {
		for _, before := range []bool{true, false} {
			when := "lost-response"
			if before {
				when = "not-sent"
			}
			t.Run(string(tc.action)+"/"+when, func(t *testing.T) {
				ctx := t.Context()
				c, s := fixture(t, 2)
				d := take(t, s)
				initial := "leased"
				if tc.running {
					start(t, s, d, 1)
					initial = "running"
				}
				if err := settleScript.Load(ctx, c).Err(); err != nil {
					t.Fatal(err)
				}
				out := protocol.Settlement{Action: tc.action}
				if tc.state == "retrying" {
					out.Delay = time.Minute
					out.Reason = "later"
				}
				s.client = &dropReply{Scripter: c, before: before}
				if _, err := s.Settle(ctx, d.Credential, out); !errors.Is(err, protocol.ErrUnknown) || !errors.Is(err, io.ErrUnexpectedEOF) {
					t.Fatal(err)
				}
				s.client = c
				if before {
					checkState(t, c, s, initial, d.Token)
					if _, err := s.Lookup(ctx, d.Credential, out); !errors.Is(err, protocol.ErrUnknown) {
						t.Fatal(err)
					}
					checkState(t, c, s, initial, d.Token)
				} else {
					checkState(t, c, s, tc.state, "")
				}
				reply, err := s.Settle(ctx, d.Credential, out)
				if err != nil || reply.Duplicate == before {
					t.Fatal(reply, err)
				}
				prior, err := s.Lookup(ctx, d.Credential, out)
				if err != nil || !prior.Duplicate || prior.State != reply.State || prior.DueMS != reply.DueMS {
					t.Fatal(prior, reply, err)
				}
				if tc.state == "retrying" {
					due, err := c.ZScore(ctx, s.prefix+"delayed", "j").Result()
					if err != nil || int64(due) != prior.DueMS {
						t.Fatal(due, prior, err)
					}
				}
				changed := out
				changed.Reason = "different"
				if _, err := s.Settle(ctx, d.Credential, changed); !errors.Is(err, protocol.ErrConflict) {
					t.Fatal(err)
				}
				checkState(t, c, s, tc.state, "")
				keys := s.receiptKeys(d.Credential)
				key := keys[len(keys)-1]
				if ttl := c.PTTL(ctx, key).Val(); ttl <= 0 || ttl > receiptTTL {
					t.Fatal(ttl)
				}
				if err := c.Del(ctx, key).Err(); err != nil {
					t.Fatal(err)
				}
				if _, err := s.Lookup(ctx, d.Credential, out); !errors.Is(err, protocol.ErrUnknown) {
					t.Fatal(err)
				}
				if tc.action == protocol.Ack {
					if _, err := s.Settle(ctx, d.Credential, out); !errors.Is(err, protocol.ErrUnknown) {
						t.Fatal(err)
					}
				}
				checkState(t, c, s, tc.state, "")
			})
		}
	}
}

func TestReceiptAfterReclaim(t *testing.T) {
	ctx := t.Context()
	c, s := fixture(t, 2)
	old := take(t, s)
	start(t, s, old, 1)
	out := protocol.Settlement{Action: protocol.Retry, Reason: "temporary", Delay: time.Minute}
	r, err := s.Settle(ctx, old.Credential, out)
	if err != nil || r.State != "retrying" {
		t.Fatal(r, err)
	}
	if err := c.ZAddXX(ctx, s.prefix+"delayed", redis.Z{Member: "j", Score: 0}).Err(); err != nil {
		t.Fatal(err)
	}
	next := take(t, s)
	start(t, s, next, 2)
	replay, err := s.Settle(ctx, old.Credential, out)
	if err != nil || !replay.Duplicate || replay.DueMS != r.DueMS {
		t.Fatal(replay, err)
	}
	checkState(t, c, s, "running", next.Token)
	final, err := s.Settle(ctx, next.Credential, out)
	if err != nil || final.State != "dead" {
		t.Fatal(final, err)
	}
	checkState(t, c, s, "dead", "")
	if ok, err := s.Replay(ctx, "j", 1); !ok || err != nil {
		t.Fatal(ok, err)
	}
	checkState(t, c, s, "ready", "")
	replay, err = s.Settle(ctx, next.Credential, out)
	if err != nil || !replay.Duplicate || replay.State != "dead" {
		t.Fatal(replay, err)
	}
	checkState(t, c, s, "ready", "")
}

func TestRecoveryLimit(t *testing.T) {
	c, s := fixture(t, 1)
	for i := range recoveryLimit {
		d := take(t, s)
		if d.Recoveries != i {
			t.Fatal(d)
		}
		expire(t, c, s)
	}
	if d, err := s.Claim(t.Context(), time.Minute); d != nil || err != nil {
		t.Fatal(d, err)
	}
	checkState(t, c, s, "dead", "")
	rows, err := s.Dead(t.Context(), 1)
	if err != nil || len(rows) != 1 || rows[0].Attempts != 0 || rows[0].Recoveries != recoveryLimit || rows[0].Error != "recovery exhausted" {
		t.Fatal(rows, err)
	}
}

func TestCorruptReadyDoesNotPop(t *testing.T) {
	ctx := t.Context()
	c, s := fixture(t, 1)
	if err := c.HDel(ctx, s.prefix+"bodies", "j").Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Claim(ctx, time.Second); !errors.Is(err, protocol.ErrProtocol) {
		t.Fatal(err)
	}
	checkState(t, c, s, "ready", "")
}

func TestSameClaimRequest(t *testing.T) {
	c, s := fixture(t, 1)
	ctx := t.Context()
	if _, err := s.Enqueue(ctx, protocol.Message{Task: "test", Timeout: time.Second, ID: "other", Payload: []byte("0"), MaxAttempts: 1}); err != nil {
		t.Fatal(err)
	}
	keys := s.extra("claim:fixed")
	for range 2 {
		raw, err := claimScript.Run(ctx, c, keys, 60000, recoveryLimit, 0, 0, "token").Slice()
		if err != nil || len(raw) != 5 {
			t.Fatal(raw, err)
		}
		row, ok := raw[4].([]any)
		if !ok || len(row) != 10 || row[0] != "j" || row[3] != "1" {
			t.Fatal(row, err)
		}
	}
	if next := take(t, s); next.ID != "other" {
		t.Fatal(next)
	}
	checkState(t, c, s, "leased", "token")
}

func TestEnqueueLostReply(t *testing.T) {
	for _, before := range []bool{true, false} {
		ctx := t.Context()
		c, s := fixture(t, 1)
		if err := enqueueScript.Load(ctx, c).Err(); err != nil {
			t.Fatal(err)
		}
		s.client = &dropReply{Scripter: c, before: before}
		m := protocol.Message{Task: "charge", ID: "candidate", Payload: []byte("42"), MaxAttempts: 1, Timeout: time.Minute, IdempotencyKey: "order", DeduplicationWindow: time.Hour}
		if id, err := s.Enqueue(ctx, m); id != m.ID || !errors.Is(err, protocol.ErrUnknown) || !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatal(id, err)
		}
		want := m.ID
		m.ID = "retry"
		if before {
			want = m.ID
		}
		if id, err := s.Enqueue(ctx, m); err != nil || id != want {
			t.Fatal(id, err, want)
		}
		if ids, err := c.LRange(ctx, s.prefix+"ready", 0, -1).Result(); err != nil || len(ids) != 2 || ids[0] != "j" || ids[1] != want {
			t.Fatal(ids, err)
		}
	}
}

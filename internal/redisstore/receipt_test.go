package redisstore

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/haonox/gantry/internal/protocol"
	"github.com/redis/go-redis/v9"
)

// A worker upgraded during the lookup window must still recognize the old
// v4 digest and the original due time, even after the job has moved on.
func TestLegacyReceipt(t *testing.T) {
	ctx := t.Context()
	c, s := fixture(t, 2)
	d := take(t, s)
	start(t, s, d, 1)
	out := protocol.Settlement{Action: protocol.Retry, Delay: time.Minute, Reason: "retry:later"}
	r, err := s.Settle(ctx, d.Credential, out)
	if err != nil {
		t.Fatal(err)
	}
	id := sha256.Sum256([]byte(fmt.Sprintf("%q/%d/%q", d.ID, d.Generation, d.Token)))
	legacy := s.prefix + fmt.Sprintf("receipt:%x", id)
	compact := s.prefix + "receipt:b:" + string(id[:])
	if err := c.Del(ctx, compact).Err(); err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256([]byte("retry/60000000000/retry:later"))
	if err := c.HSet(ctx, legacy, "digest", digest[:], "state", "retrying", "due", r.DueMS, "at", r.DueMS-60000).Err(); err != nil {
		t.Fatal(err)
	}
	if err := c.PExpire(ctx, legacy, 30*time.Second).Err(); err != nil {
		t.Fatal(err)
	}
	deadline := c.Do(ctx, "PEXPIRETIME", legacy)
	if deadline.Err() != nil {
		t.Fatal(deadline.Err())
	}
	before := snapshot(t, c)
	r.Duplicate = true
	if got, err := s.Lookup(ctx, d.Credential, out); err != nil || got != r {
		t.Fatal(got, err)
	}
	if got, err := s.Settle(ctx, d.Credential, out); err != nil || got != r {
		t.Fatal(got, err)
	}
	if _, err := s.Settle(ctx, d.Credential, protocol.Settlement{Action: protocol.Ack}); !errors.Is(err, protocol.ErrConflict) {
		t.Fatal(err)
	}
	if !maps.Equal(before, snapshot(t, c)) || c.Do(ctx, "PEXPIRETIME", legacy).Val() != deadline.Val() {
		t.Fatal("legacy replay rewrote evidence")
	}
	if err := c.Del(ctx, legacy).Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Lookup(ctx, d.Credential, out); !errors.Is(err, protocol.ErrUnknown) {
		t.Fatal(err)
	}
}

func TestCompactReceiptBinaryAndExpiry(t *testing.T) {
	ctx := t.Context()
	c, s := fixture(t, 1)
	d := take(t, s)
	start(t, s, d, 1)
	// This fingerprint contains both NUL and a colon.
	out := protocol.Settlement{Action: protocol.Ack, Reason: "14"}
	digest := sha256.Sum256([]byte("ack/0/14"))
	if _, err := s.Settle(ctx, d.Credential, out); err != nil {
		t.Fatal(err)
	}
	keys := s.receiptKeys(d.Credential)
	key := keys[len(keys)-1]
	raw, err := c.Get(ctx, key).Result()
	if err != nil || !strings.HasPrefix(raw, string(digest[:])+"C") || !strings.HasSuffix(raw, ":0") || c.Exists(ctx, keys[len(keys)-2]).Val() != 0 {
		t.Fatal("bad compact receipt", err)
	}
	if err := c.PExpire(ctx, key, 20*time.Second).Err(); err != nil {
		t.Fatal(err)
	}
	until, err := c.Do(ctx, "PEXPIRETIME", key).Int64()
	if err != nil {
		t.Fatal(err)
	}
	if r, err := s.Settle(ctx, d.Credential, out); err != nil || !r.Duplicate || r.State != "completed" {
		t.Fatal(r, err)
	}
	if r, err := s.Lookup(ctx, d.Credential, out); err != nil || !r.Duplicate {
		t.Fatal(r, err)
	}
	if after, err := c.Do(ctx, "PEXPIRETIME", key).Int64(); err != nil || after != until {
		t.Fatal("sliding TTL", after, err)
	}
	if err := c.PExpireAt(ctx, key, time.UnixMilli(1)).Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Lookup(ctx, d.Credential, out); !errors.Is(err, protocol.ErrUnknown) {
		t.Fatal(err)
	}
}

func TestReceiptCorruptionBeforeCommit(t *testing.T) {
	ctx := t.Context()
	c, s := fixture(t, 1)
	d := take(t, s)
	start(t, s, d, 1)
	keys := s.receiptKeys(d.Credential)
	legacy, compact := keys[len(keys)-2], keys[len(keys)-1]
	check := func() {
		t.Helper()
		before := snapshot(t, c)
		for _, op := range []bool{true, false} {
			if _, err := s.submit(ctx, d.Credential, protocol.Settlement{Action: protocol.Ack}, op); !errors.Is(err, protocol.ErrProtocol) {
				t.Fatal("corruption silently accepted", err)
			}
		}
		if !maps.Equal(before, snapshot(t, c)) {
			t.Fatal("modified state before rejecting receipt")
		}
	}
	if err := c.HSet(ctx, legacy, "state", "completed").Err(); err != nil {
		t.Fatal(err)
	}
	check()
	if err := c.Del(ctx, legacy).Err(); err != nil {
		t.Fatal(err)
	}
	if err := c.HSet(ctx, compact, "unexpected", "hash").Err(); err != nil {
		t.Fatal(err)
	}
	check()
	for _, bad := range []string{"", "?123:0", "T123:0", "C123:5", "C-1:0", "C123:0:0", "R123:01", "D123:", "C:0"} {
		if err := c.Set(ctx, compact, strings.Repeat("x", 32)+bad, time.Minute).Err(); err != nil {
			t.Fatal(err)
		}
		check()
	}
}

// Revoking SET on the receipt must fail before the running job is removed.
func TestReceiptWriteDenied(t *testing.T) {
	ctx := t.Context()
	c, s := fixture(t, 1)
	d := take(t, s)
	start(t, s, d, 1)
	if err := c.Do(ctx, "ACL", "SETUSER", "limited", "on", ">test", "~*", "+@all", "-set").Err(); err != nil {
		t.Fatal(err)
	}
	limited := redis.NewClient(&redis.Options{Network: "unix", Addr: c.Options().Addr, Username: "limited", Password: "test", MaxRetries: -1})
	defer limited.Close()
	if err := limited.Ping(ctx).Err(); err != nil {
		t.Fatal(err)
	}
	s.client = limited
	before := snapshot(t, c)
	if _, err := s.Settle(ctx, d.Credential, protocol.Settlement{Action: protocol.Ack}); !errors.Is(err, protocol.ErrProtocol) || !strings.Contains(err.Error(), "receipt SET denied") {
		t.Fatal(err)
	}
	if !maps.Equal(before, snapshot(t, c)) {
		t.Fatal("SET refusal lost the job")
	}
}

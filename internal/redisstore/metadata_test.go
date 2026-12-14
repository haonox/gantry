package redisstore

import (
	"errors"
	"maps"
	"testing"
	"time"

	"github.com/haonox/gantry/internal/protocol"
	"github.com/haonox/gantry/internal/testutil"
)

// Tags and IDs can share arbitrary bytes. Redis must return
// timeout nanoseconds exactly even above the range of exact Lua integers.
func TestMetadataIsolationAndCleanup(t *testing.T) {
	ctx, c := t.Context(), testutil.Redis(t)
	s := New(c, "default", "test")
	key := s.prefix + "metadata"
	m := protocol.Message{ID: "a\x00", Task: "send:v1", Payload: []byte("42"), Timeout: 1<<63 - 1, MaxAttempts: 1<<31 - 1}
	other := protocol.Message{ID: "ta\x00", Task: "second", Payload: []byte("0"), Timeout: 1, MaxAttempts: 1}
	for _, msg := range []protocol.Message{m, other} {
		if _, err := s.Enqueue(ctx, msg); err != nil {
			t.Fatal(err)
		}
	}
	checkSize := func(n int64) {
		t.Helper()
		if got, err := c.HLen(ctx, s.prefix+"generations").Result(); err != nil || got != n/6 {
			t.Fatalf("generations has %d fields, want %d: %v", got, n/6, err)
		}
		if got, err := c.HLen(ctx, key).Result(); err != nil || got != n {
			t.Fatalf("metadata has %d fields, want %d: %v", got, n, err)
		}
	}
	checkSize(12)
	claim := func(msg protocol.Message, gen, deliveries int64) *protocol.Delivery {
		t.Helper()
		d := take(t, s)
		if d.ID != msg.ID || d.Task != msg.Task || d.MaxAttempts != msg.MaxAttempts || d.Timeout != msg.Timeout ||
			d.Generation != gen || d.Deliveries != deliveries || d.Recoveries != 0 || d.CreatedAt.IsZero() {
			t.Fatalf("unexpected delivery: %+v", d)
		}
		start(t, s, d, 1)
		return d
	}
	a := claim(m, 1, 1)
	if _, err := s.Settle(ctx, a.Credential, protocol.Settlement{Action: protocol.Archive, Reason: "first"}); err != nil {
		t.Fatal(err)
	}
	if ok, err := s.Replay(ctx, m.ID, 1); err != nil || !ok {
		t.Fatal(ok, err)
	}
	checkSize(12)
	b := claim(other, 1, 1)
	if _, err := s.Settle(ctx, b.Credential, protocol.Settlement{Action: protocol.Ack}); err != nil {
		t.Fatal(err)
	}
	checkSize(6)
	next := claim(m, 2, 2)
	if !next.CreatedAt.Equal(a.CreatedAt) {
		t.Fatal("replay replaced enqueue time")
	}
	if _, err := s.Settle(ctx, next.Credential, protocol.Settlement{Action: protocol.Archive, Reason: "again"}); err != nil {
		t.Fatal(err)
	}
	rows, err := s.Dead(ctx, 10)
	if err != nil || len(rows) != 1 || rows[0].Task != m.Task || rows[0].PreviousAttempts != 1 || rows[0].PreviousError != "first" {
		t.Fatal(rows, err)
	}
	if ok, err := s.Discard(ctx, m.ID, 2); err != nil || !ok {
		t.Fatal(ok, err)
	}
	checkSize(0)
}

func TestClaimRequiresMetadataBeforePop(t *testing.T) {
	ctx := t.Context()
	c, s := fixture(t, 2)
	for _, tag := range []string{"p", "l", "g", "a", "d", "r", "f"} {
		key, field := s.prefix+"metadata", tag+"j"
		if tag == "g" {
			key, field = s.prefix+"generations", "j"
		}
		value, err := c.HGet(ctx, key, field).Result()
		if err != nil {
			t.Fatal(err)
		}
		if err := c.HDel(ctx, key, field).Err(); err != nil {
			t.Fatal(err)
		}
		before := snapshot(t, c)
		if _, err := s.Claim(ctx, time.Minute); !errors.Is(err, protocol.ErrProtocol) || !maps.Equal(before, snapshot(t, c)) {
			t.Fatalf("missing %q: claim changed state or returned %v", field, err)
		}
		if err := c.HSet(ctx, key, field, value).Err(); err != nil {
			t.Fatal(err)
		}
	}
	d := take(t, s)
	if d.Deliveries != 1 {
		t.Fatal(d)
	}
}

func TestClaimRejectsDamagedAttributes(t *testing.T) {
	ctx := t.Context()
	c, s := fixture(t, 2)
	key := s.prefix + "metadata"
	for _, value := range []string{"", "0:1:task", "1:0:task", "1:1:", "1:9223372036854775808:task", "1:2.5:task", "x:1:task"} {
		if err := c.HSet(ctx, key, "pj", value).Err(); err != nil {
			t.Fatal(err)
		}
		before := snapshot(t, c)
		if _, err := s.Claim(ctx, time.Minute); !errors.Is(err, protocol.ErrProtocol) || !maps.Equal(before, snapshot(t, c)) {
			t.Fatalf("damaged attributes %q: changed state or returned %v", value, err)
		}
	}
}

func TestClaimValidatesExactDeliveryCount(t *testing.T) {
	ctx := t.Context()
	c, s := fixture(t, 2)
	key := s.prefix + "metadata"
	for _, value := range []string{"01", "1.0", "1e3", "-1", "9223372036854775807", "9223372036854775808"} {
		if err := c.HSet(ctx, key, "dj", value).Err(); err != nil {
			t.Fatal(err)
		}
		before := snapshot(t, c)
		if _, err := s.Claim(ctx, time.Minute); !errors.Is(err, protocol.ErrProtocol) || !maps.Equal(before, snapshot(t, c)) {
			t.Fatalf("bad delivery count %q: changed state or returned %v", value, err)
		}
	}
	if err := c.HSet(ctx, key, "dj", "9007199254740992").Err(); err != nil {
		t.Fatal(err)
	}
	if d := take(t, s); d.Deliveries != 9007199254740993 {
		t.Fatal(d.Deliveries)
	}
}

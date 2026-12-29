package redisstore

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/haonox/gantry/internal/protocol"
	"github.com/haonox/gantry/internal/testutil"
	"github.com/redis/go-redis/v9"
)

func batchFixture(t *testing.T, sizes ...int) (*redis.Client, *Store) {
	t.Helper()
	c := testutil.Redis(t)
	s := New(c, "test", "batch")
	for i, n := range sizes {
		_, err := s.Enqueue(t.Context(), protocol.Message{Task: "batch", ID: fmt.Sprint(i), Payload: make([]byte, n), MaxAttempts: 2, Timeout: time.Minute})
		if err != nil {
			t.Fatal(err)
		}
	}
	return c, s
}

func TestBatchBoundsAndFIFO(t *testing.T) {
	ctx := t.Context()
	const half = 1 << 19
	c, s := batchFixture(t, half, half, 1, 2*half+1, 2)
	for _, bad := range []int{0, -1, 33} {
		if _, err := s.Poll(ctx, time.Minute, protocol.DeadRetention{}, bad); !errors.Is(err, protocol.ErrProtocol) {
			t.Fatal(err)
		}
	}
	seen := map[string]bool{}
	id := 0
	for _, want := range []int{2, 1, 1, 1, 0} {
		p, err := s.Poll(ctx, time.Minute, protocol.DeadRetention{}, 32)
		if err != nil || len(p.Deliveries) != want {
			t.Fatalf("want %d got %d: %v", want, len(p.Deliveries), err)
		}
		for _, d := range p.Deliveries {
			if d.ID != fmt.Sprint(id) || d.Token == "" || seen[d.Token] || d.Deliveries != 1 || !d.SafeUntil.Equal(p.Deliveries[0].SafeUntil) {
				t.Fatal(d.ID, d.Deliveries)
			}
			seen[d.Token] = true
			id++
		}
	}
	if n := c.ZCard(ctx, s.prefix+"leases").Val(); n != 5 {
		t.Fatal(n)
	}
}

// No grant, marker or popped prefix on a bad later candidate.
func TestBatchPreflight(t *testing.T) {
	for _, bad := range []string{"duplicate", "body", "counter", "owner", "phase"} {
		t.Run(bad, func(t *testing.T) {
			ctx := t.Context()
			c, s := batchFixture(t, 1, 1, 1)
			var err error
			switch bad {
			case "duplicate":
				err = c.LSet(ctx, s.prefix+"ready", 2, "0").Err()
			case "body":
				err = c.HDel(ctx, s.prefix+"bodies", "2").Err()
			case "counter":
				err = c.HSet(ctx, s.prefix+"metadata", "d2", "9223372036854775807").Err()
			case "owner":
				err = c.HSet(ctx, s.prefix+"owners", "2", "stale").Err()
			case "phase":
				err = c.HSet(ctx, s.prefix+"phases", "2", "running").Err()
			}
			if err != nil {
				t.Fatal(err)
			}
			before := snapshot(t, c)
			p, err := s.Poll(ctx, time.Minute, protocol.DeadRetention{}, 4)
			if !errors.Is(err, protocol.ErrProtocol) || len(p.Deliveries) != 0 || !maps.Equal(before, snapshot(t, c)) {
				t.Fatal(p, err)
			}
		})
	}
}

// Retransmission after a partial batch, Start, release and expiry
// must neither consume new work nor move tokens into a different slot.
func TestBatchReplay(t *testing.T) {
	ctx := t.Context()
	c, s := batchFixture(t, 1, 1, 1, 1)
	tokens := []any{"alpha", "beta", "gamma", "delta"}
	keys := s.extra("claim:b:test")
	replay := func(want ...string) []*protocol.Delivery {
		t.Helper()
		args := append([]any{60000, recoveryLimit, 0, 0}, tokens...)
		sent := time.Now()
		raw, err := claimScript.Run(ctx, c, keys, args...).Slice()
		if err != nil {
			t.Fatal(err)
		}
		p, err := s.decodePoll(raw, tokens, sent, time.Minute, protocol.DeadRetention{})
		if err != nil || len(p.Deliveries) != len(want) {
			t.Fatal(p, err)
		}
		for i, d := range p.Deliveries {
			if d.ID != want[i] || d.Deliveries != 1 || d.Token != tokens[int(d.ID[0]-'0')] {
				t.Fatal(d)
			}
		}
		return p.Deliveries
	}
	batch := replay("0", "1", "2", "3")
	if ok, err := s.Cancel(ctx, "3", 1); !ok || err != nil {
		t.Fatal(ok, err)
	}
	if ttl := c.PTTL(ctx, keys[len(keys)-1]).Val(); ttl < 59*time.Second || ttl > time.Minute {
		t.Fatal(ttl)
	}
	if _, err := s.Enqueue(ctx, protocol.Message{ID: "new", Task: "batch", MaxAttempts: 1, Timeout: time.Minute}); err != nil {
		t.Fatal(err)
	}
	replay("0", "1", "2")
	start(t, s, batch[0], 1)
	if _, err := s.Settle(ctx, batch[1].Credential, protocol.Settlement{Action: protocol.Release}); err != nil {
		t.Fatal(err)
	}
	replay("2")
	if err := c.ZAddXX(ctx, s.prefix+"leases", redis.Z{Member: "2", Score: 0}).Err(); err != nil {
		t.Fatal(err)
	}
	replay()
	p, err := s.Poll(ctx, time.Minute, protocol.DeadRetention{}, 4)
	if err != nil || len(p.Deliveries) != 3 || p.Deliveries[0].ID != "new" || p.Deliveries[1].ID != "1" || p.Deliveries[2].ID != "2" || p.Deliveries[2].Recoveries != 1 {
		t.Fatal(p, err)
	}
	replay()
	if _, err := s.Start(ctx, batch[2].Credential); !errors.Is(err, protocol.ErrLeaseLost) {
		t.Fatal(err)
	}
	start(t, s, p.Deliveries[2], 1)
}

func TestBatchLostReply(t *testing.T) {
	for _, before := range []bool{false, true} {
		ctx := t.Context()
		c, s := batchFixture(t, 1, 1, 1, 1, 1)
		if err := claimScript.Load(ctx, c).Err(); err != nil {
			t.Fatal(err)
		}
		s.client = &dropReply{Scripter: c, before: before}
		p, err := s.Poll(ctx, time.Minute, protocol.DeadRetention{}, 4)
		if !errors.Is(err, protocol.ErrUnknown) || len(p.Deliveries) != 0 {
			t.Fatal(p, err)
		}
		s.client = c
		want := 4
		if before {
			want = 0
		}
		st, err := s.Stats(ctx)
		if err != nil || st.Leased != int64(want) || st.Ready != int64(5-want) || st.Running != 0 {
			t.Fatal(st, err)
		}
		for i := range want {
			if err := c.ZAddXX(ctx, s.prefix+"leases", redis.Z{Member: fmt.Sprint(i), Score: 0}).Err(); err != nil {
				t.Fatal(err)
			}
		}
		p, err = s.Poll(ctx, time.Minute, protocol.DeadRetention{}, 8)
		if err != nil || len(p.Deliveries) != 5 {
			t.Fatal(p, err)
		}
		for _, d := range p.Deliveries {
			start(t, s, d, 1)
		}
	}
}

func TestMalformedBatchReply(t *testing.T) {
	row := []any{"a", "1", "1", "1", "0", "task", "1", "2", "1", "1"}
	second := slices.Clone(row)
	second[0], second[9] = "b", "2"
	for _, bad := range []any{row, second[:9], false, []any{"b", nil, "1", "1", "0", "task", "1", "2", "1", "2"}} {
		s := New(malformedReply{value: []any{"claimed", "2", "0", "0", row, bad}}, "test", "batch")
		if p, err := s.Poll(t.Context(), time.Minute, protocol.DeadRetention{}, 2); !errors.Is(err, protocol.ErrProtocol) || len(p.Deliveries) != 0 {
			t.Fatal(p, err)
		}
	}
}

// Competing clients must get disjoint, FIFO prefixes. Their
// individual Start/ACK credentials remain independent across batch boundaries.
func TestConcurrentBatchClaims(t *testing.T) {
	ctx := t.Context()
	c, s := batchFixture(t, make([]int, 65)...)
	type outcome struct {
		p   protocol.Poll
		err error
	}
	results := make(chan outcome, 3)
	ready := make(chan struct{})
	for range 3 {
		other := redis.NewClient(&redis.Options{Network: "unix", Addr: c.Options().Addr, MaxRetries: -1})
		t.Cleanup(func() { _ = other.Close() })
		store := New(other, "test", "batch")
		go func() {
			<-ready
			p, err := store.Poll(ctx, time.Minute, protocol.DeadRetention{}, 32)
			results <- outcome{p, err}
		}()
	}
	close(ready)
	var groups []int
	seen := map[string]bool{}
	for range 3 {
		r := <-results
		if r.err != nil || len(r.p.Deliveries) == 0 {
			t.Fatal(r.err)
		}
		groups = append(groups, len(r.p.Deliveries))
		first, err := strconv.Atoi(r.p.Deliveries[0].ID)
		if err != nil {
			t.Fatal(err)
		}
		for i, d := range r.p.Deliveries {
			if seen[d.ID] || d.ID != strconv.Itoa(first+i) || d.Deliveries != 1 {
				t.Fatal(d.ID)
			}
			seen[d.ID] = true
			start(t, s, d, 1)
			if _, err := s.Settle(ctx, d.Credential, protocol.Settlement{Action: protocol.Ack}); err != nil {
				t.Fatal(err)
			}
		}
	}
	slices.Sort(groups)
	if !slices.Equal(groups, []int{1, 32, 32}) || len(seen) != 65 {
		t.Fatal(groups, len(seen))
	}
	st, err := s.Stats(ctx)
	if err != nil || st.Ready+st.Leased+st.Running != 0 {
		t.Fatal(st, err)
	}
}

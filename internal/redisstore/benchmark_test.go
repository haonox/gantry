package redisstore

import (
	"crypto/rand"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/haonox/gantry/internal/protocol"
	"github.com/haonox/gantry/internal/testutil"
)

// All four operations run on every iteration. Report phase costs separately
// without bypassing authorization, ownership checks or the completion receipt.
func BenchmarkProtocol(b *testing.B) {
	ctx := b.Context()
	c := testutil.Redis(b)
	s := New(c, "default", "default")
	m := protocol.Message{Task: "bench", Payload: []byte(`{"v":42}`), MaxAttempts: 5, Timeout: 30 * time.Minute}
	var enqueue, claim, start, ack time.Duration

	b.ReportAllocs()
	for b.Loop() {
		m.ID = rand.Text()
		t0 := time.Now()
		if _, err := s.Enqueue(ctx, m); err != nil {
			b.Fatal(err)
		}
		t1 := time.Now()
		d, err := s.Claim(ctx, 30*time.Second)
		if err != nil || d == nil || d.ID != m.ID {
			b.Fatal(d, err)
		}
		t2 := time.Now()
		if n, err := s.Start(ctx, d.Credential); err != nil || n != 1 {
			b.Fatal(n, err)
		}
		t3 := time.Now()
		r, err := s.Settle(ctx, d.Credential, protocol.Settlement{Action: protocol.Ack})
		if err != nil || r.Duplicate || r.State != "completed" {
			b.Fatal(r, err)
		}
		enqueue += t1.Sub(t0)
		claim += t2.Sub(t1)
		start += t3.Sub(t2)
		ack += time.Since(t3)
	}
	// Count Redis commands inside Lua, including the typed length probes.
	// The other ZCARD is Claim's dead count. HSET counts commands, not fields.
	stats, err := c.Info(ctx, "commandstats").Result()
	if err != nil {
		b.Fatal(err)
	}
	calls := make(map[string]int)
	for line := range strings.SplitSeq(stats, "\r\n") {
		command, fields, found := strings.Cut(line, ":")
		if !found {
			continue
		}
		var n int
		if _, err := fmt.Sscanf(fields, "calls=%d,", &n); err != nil {
			b.Fatal(err)
		}
		calls[strings.TrimPrefix(command, "cmdstat_")] = n
	}
	for _, command := range []string{"type", "hlen", "llen", "zcard", "hset", "hget", "hmget", "hdel"} {
		b.ReportMetric(float64(calls[command])/float64(b.N), strings.ToUpper(command)+"/job")
	}
	for label, cost := range map[string]time.Duration{"enqueue": enqueue, "claim": claim, "start": start, "ack": ack} {
		b.ReportMetric(float64(cost)/float64(b.N), "ns/"+label)
	}
}

func BenchmarkRenewBatch(b *testing.B) {
	for _, size := range []int{1, 16, protocol.MaxRenewBatch} {
		b.Run(strconv.Itoa(size), func(b *testing.B) {
			ctx := b.Context()
			s := New(testutil.Redis(b), "default", "default")
			keys := make([]protocol.Credential, size)
			for i := range keys {
				m := protocol.Message{ID: strconv.Itoa(i), Task: "bench", Payload: []byte("42"), Timeout: time.Minute, MaxAttempts: 5}
				if _, err := s.Enqueue(ctx, m); err != nil {
					b.Fatal(err)
				}
				d, err := s.Claim(ctx, 30*time.Second)
				if err != nil || d == nil {
					b.Fatal(d, err)
				}
				keys[i] = d.Credential
				if _, err := s.Start(ctx, d.Credential); err != nil {
					b.Fatal(err)
				}
			}
			// Millisecond scores would make most tight-loop renewals no-ops.
			// Advance the requested expiry so each sample includes actual writes.
			lease := 30 * time.Second
			b.ReportAllocs()
			for b.Loop() {
				lease += time.Millisecond
				ok, err := s.RenewBatch(ctx, keys, lease)
				if err != nil || len(ok) != size {
					b.Fatal(ok, err)
				}
				for _, v := range ok {
					if !v {
						b.Fatal("lost lease")
					}
				}
			}
			b.ReportMetric(float64(b.Elapsed())/float64(b.N*size), "ns/lease")
		})
	}
}

func BenchmarkQueueStats(b *testing.B) {
	for _, n := range []int{1, 10000} {
		b.Run(strconv.Itoa(n), func(b *testing.B) {
			ctx := b.Context()
			s := New(testutil.Redis(b), "default", "default")
			for range n {
				m := protocol.Message{ID: rand.Text(), Task: "bench", Payload: []byte("42"), Timeout: time.Minute, MaxAttempts: 5}
				if _, err := s.Enqueue(ctx, m); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportAllocs()
			for b.Loop() {
				st, err := s.Stats(ctx)
				if err != nil || st.Ready != int64(n) {
					b.Fatal(st, err)
				}
			}
		})
	}
}

package redisstore

import (
	"errors"
	"testing"
	"time"

	"github.com/haonox/gantry/internal/protocol"
	"github.com/haonox/gantry/internal/testutil"
	"github.com/redis/go-redis/v9"
)

// A real cluster-enabled node validates every declared script key,
// including the per-request marker and per-delivery receipt.
func TestClusterScriptSlots(t *testing.T) {
	if testing.Short() {
		t.Skip("starts a private cluster node")
	}
	ctx := t.Context()
	n := testutil.ClusterNode(t)
	cluster := redis.NewClusterClient(&redis.ClusterOptions{Addrs: []string{"127.0.0.1:" + n.Port}, MaxRetries: -1})
	defer cluster.Close()
	s := New(cluster, "tenant:one", "mail")
	m := protocol.Message{Task: "test", ID: "j", Payload: []byte("42"), Timeout: time.Minute, MaxAttempts: 2, IdempotencyKey: "key", DeduplicationWindow: time.Hour}
	if _, err := s.Enqueue(ctx, m); err != nil {
		t.Fatal(err)
	}
	if info, ok, err := s.Inspect(ctx, m.ID); err != nil || !ok || info.State != "ready" {
		t.Fatal(info, ok, err)
	}
	a := take(t, s)
	start(t, s, a, 1)
	if err := s.Renew(ctx, a.Credential, time.Minute); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Settle(ctx, a.Credential, protocol.Settlement{Action: protocol.Archive, Reason: "bad"}); err != nil {
		t.Fatal(err)
	}
	if rows, err := s.Dead(ctx, 1); err != nil || len(rows) != 1 {
		t.Fatal(rows, err)
	}
	if ok, err := s.Replay(ctx, a.ID, 1); !ok || err != nil {
		t.Fatal(ok, err)
	}
	if stats, err := s.Stats(ctx); err != nil || stats.Ready != 1 {
		t.Fatal(stats, err)
	}
	broken := New(n.Client, "tenant:one", "mail")
	broken.keys[0] = "gantry:v4:{different}:ready"
	if _, err := broken.Claim(ctx, time.Minute); !errors.Is(err, protocol.ErrProtocol) || !redis.HasErrorPrefix(err, "CROSSSLOT") {
		t.Fatal(err)
	}
	m.ID, m.IdempotencyKey = "second", "second"
	if _, err := s.Enqueue(ctx, m); err != nil {
		t.Fatal(err)
	}
	batch, err := s.Poll(ctx, time.Minute, protocol.DeadRetention{}, 4)
	if err != nil || len(batch.Deliveries) != 2 {
		t.Fatal(batch, err)
	}
	for _, b := range batch.Deliveries {
		start(t, s, b, 1)
		if _, err := s.Settle(ctx, b.Credential, protocol.Settlement{Action: protocol.Ack}); err != nil {
			t.Fatal(err)
		}
	}
	m.ID, m.IdempotencyKey = "third", "third"
	if _, err := s.Enqueue(ctx, m); err != nil {
		t.Fatal(err)
	}
	d := take(t, s)
	if ok, err := s.Cancel(ctx, d.ID, 1); err != nil || !ok {
		t.Fatal(ok, err)
	}
	if ok, err := s.Revoked(ctx, d.Credential); err != nil || !ok {
		t.Fatal(ok, err)
	}
}

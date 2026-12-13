// Package redisstore implements Gantry's single-queue Redis v3 protocol.
package redisstore

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"embed"
	"encoding/base64"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/haonox/gantry/internal/protocol"
	"github.com/redis/go-redis/v9"
)

//go:embed lua/*.lua
var scripts embed.FS

func script(name string) *redis.Script {
	read := func(file string) string {
		b, err := scripts.ReadFile("lua/" + file + ".lua")
		if err != nil {
			panic(err)
		}
		return string(b)
	}
	return redis.NewScript(read("common") + "\n" + read(name))
}

var (
	enqueueScript = script("enqueue")
	claimScript   = script("claim")
	startScript   = script("start")
	renewScript   = script("renew")
	settleScript  = script("settle")
	statsScript   = script("stats")
	deadScript    = script("dead")
	resolveScript = script("resolve")
)

const (
	receiptTTL    = time.Minute
	recoveryLimit = 10
)

type Store struct {
	client redis.Scripter
	prefix string
	queue  string
	keys   []string
}

func New(client redis.Scripter, namespace, queue string) *Store {
	encode := base64.RawURLEncoding.EncodeToString
	prefix := "gantry:v3:{" + encode([]byte(namespace)) + ":" + encode([]byte(queue)) + "}:"
	keys := []string{
		"ready", "delayed", "leases", "dead", "bodies", "limits", "generations",
		"attempts", "deliveries", "recoveries", "owners", "phases", "reasons", "deferrals",
		"tasks", "timeouts", "created", "firstDefer", "previousErrors", "scopes", "fingerprints", "windows",
		"previousAttempts", "previousRecoveries", "previousFailures", "bindings", "digests", "expirations",
		"readySince", "scheduledIndex", "retryIndex", "leasedIndex", "runningIndex",
	}
	for i := range keys {
		keys[i] = prefix + keys[i]
	}
	return &Store{client: client, prefix: prefix, queue: queue, keys: keys}
}

// extra returns a fresh slice. Different deliveries share the immutable base keys.
func (s *Store) extra(suffix string) []string {
	return append(s.keys[:len(s.keys):len(s.keys)], s.prefix+suffix)
}

func millis(d time.Duration) int64 {
	if d <= 0 {
		return 0
	}
	return (d - 1).Milliseconds() + 1
}

func invalid(op string) error { return fmt.Errorf("%w: %s", protocol.ErrProtocol, op) }

// Response conversion errors are protocol failures even when the transport
// succeeded. Never back off and repeat a malformed script response.
func commandError(op string, cmd *redis.Cmd) error {
	if err := cmd.Err(); err != nil && !errors.Is(err, redis.Nil) {
		return writeError(op, err)
	}
	return invalid(op + " response type")
}

// An I/O failure cannot tell us whether the script ran. Preserve both facts.
func writeError(op string, err error) error {
	if redis.IsLoadingError(err) || redis.IsTryAgainError(err) || redis.IsClusterDownError(err) ||
		redis.IsMasterDownError(err) || redis.IsReadOnlyError(err) || redis.IsMaxClientsError(err) {
		return fmt.Errorf("%w: %s: %w", protocol.ErrUnavailable, op, err)
	}
	var serverErr redis.Error
	if errors.As(err, &serverErr) || errors.Is(err, redis.ErrClosed) {
		return fmt.Errorf("%w: %s: %w", protocol.ErrProtocol, op, err)
	}
	return fmt.Errorf("%w: %w: %s: %w", protocol.ErrUnknown, protocol.ErrUnavailable, op, err)
}

func (s *Store) Claim(ctx context.Context, lease time.Duration) (*protocol.Delivery, error) {
	result, err := s.Poll(ctx, lease, protocol.DeadRetention{})
	return result.Delivery, err
}

func (s *Store) Poll(ctx context.Context, lease time.Duration, retention protocol.DeadRetention) (protocol.Poll, error) {
	var result protocol.Poll
	if lease <= 0 || retention.MaxAge < 0 || retention.MaxJobs < 0 || retention.MaxJobs > 1<<31-1 {
		return result, invalid("claim lease")
	}
	token := rand.Text()
	keys := s.extra(fmt.Sprintf("claim:%x", sha256.Sum256([]byte(token))))
	sent := time.Now()
	cmd := claimScript.Run(ctx, s.client, keys, token, millis(lease), recoveryLimit, millis(retention.MaxAge), retention.MaxJobs)
	row, err := cmd.StringSlice()
	if err != nil {
		return result, commandError("claim", cmd)
	}
	if len(row) != 11 && len(row) != 4 {
		return result, invalid("poll reply")
	}
	count, err := strconv.ParseInt(row[len(row)-1], 10, 64)
	if err != nil || count < 0 {
		return result, invalid("dead count")
	}
	result.DeadCount = count
	removed, err := strconv.Atoi(row[len(row)-2])
	if err != nil || removed < 0 || removed > 32 || int64(removed) > count || (retention == (protocol.DeadRetention{}) && removed > 0) {
		return result, invalid("removed count")
	}
	result.Removed = removed
	if len(row) == 4 {
		ms, err := strconv.ParseInt(row[1], 10, 64)
		if row[0] != "idle" || err != nil || ms < -1 || ms > int64((1<<63-1)/time.Millisecond) {
			return result, invalid("idle hint")
		}
		result.Wait = time.Duration(ms) * time.Millisecond
		if ms > 0 {
			result.Wait = max(0, result.Wait-time.Since(sent))
		}
		return result, nil
	}
	if row[0] == "" || row[5] == "" {
		return result, invalid("claim reply")
	}
	gen, e1 := strconv.ParseInt(row[2], 10, 64)
	deliveries, e2 := strconv.ParseInt(row[3], 10, 64)
	recoveries, e3 := strconv.Atoi(row[4])
	timeout, e4 := strconv.ParseInt(row[6], 10, 64)
	max, e5 := strconv.Atoi(row[7])
	created, e6 := strconv.ParseInt(row[8], 10, 64)
	if e4 != nil || e5 != nil || e6 != nil || timeout <= 0 || max < 1 || max > 1<<31-1 || created <= 0 {
		return result, invalid("claim metadata")
	}
	if e1 != nil || e2 != nil || e3 != nil || gen < 1 || deliveries < 1 || recoveries < 0 {
		return result, invalid("claim counters")
	}
	result.Delivery = &protocol.Delivery{
		Credential: protocol.Credential{ID: row[0], Generation: gen, Token: token},
		Task:       row[5], Queue: s.queue, Timeout: time.Duration(timeout), MaxAttempts: max, CreatedAt: time.UnixMilli(created),
		Payload: []byte(row[1]), Deliveries: deliveries, Recoveries: recoveries,
		SafeUntil: protocol.SafeDeadline(sent, lease),
	}
	return result, nil
}

func (s *Store) Start(ctx context.Context, c protocol.Credential) (int, error) {
	cmd := startScript.Run(ctx, s.client, s.keys, c.ID, c.Generation, c.Token)
	n, err := cmd.Int()
	if err != nil {
		return 0, commandError("start", cmd)
	}
	switch {
	case n == 0:
		return 0, protocol.ErrLeaseLost
	case n == -1:
		return 0, protocol.ErrConflict
	case n < 0 || n > 1<<31-1:
		return 0, invalid("start reply")
	}
	return n, nil
}

func (s *Store) Renew(ctx context.Context, c protocol.Credential, lease time.Duration) error {
	ok, err := s.RenewBatch(ctx, []protocol.Credential{c}, lease)
	if err != nil {
		return err
	}
	if !ok[0] {
		return protocol.ErrLeaseLost
	}
	return nil
}

// RenewBatch returns no per-item decisions when the outcome is uncertain.
func (s *Store) RenewBatch(ctx context.Context, batch []protocol.Credential, lease time.Duration) ([]bool, error) {
	if lease <= 0 || len(batch) == 0 || len(batch) > protocol.MaxRenewBatch {
		return nil, invalid("renew arguments")
	}
	args := make([]any, 1, 1+3*len(batch))
	args[0] = millis(lease)
	for _, c := range batch {
		args = append(args, c.ID, c.Generation, c.Token)
	}
	cmd := renewScript.Run(ctx, s.client, s.keys, args...)
	row, err := cmd.Int64Slice()
	if err != nil {
		return nil, commandError("renew", cmd)
	}
	if len(row) != len(batch) {
		return nil, invalid("renew count")
	}
	ok := make([]bool, len(row))
	for i, n := range row {
		if n != 0 && n != 1 {
			return nil, invalid("renew result")
		}
		ok[i] = n == 1
	}
	return ok, nil
}

func (s *Store) Settle(ctx context.Context, c protocol.Credential, out protocol.Settlement) (protocol.Receipt, error) {
	return s.submit(ctx, c, out, false)
}

// Lookup checks an uncertain submission after the local write window closes.
func (s *Store) Lookup(ctx context.Context, c protocol.Credential, out protocol.Settlement) (protocol.Receipt, error) {
	return s.submit(ctx, c, out, true)
}

func (s *Store) receiptKey(c protocol.Credential) string {
	return fmt.Sprintf("receipt:%x", sha256.Sum256([]byte(fmt.Sprintf("%q/%d/%q", c.ID, c.Generation, c.Token))))
}

func (s *Store) submit(ctx context.Context, c protocol.Credential, out protocol.Settlement, lookup bool) (protocol.Receipt, error) {
	var r protocol.Receipt
	switch out.Action {
	case protocol.Ack, protocol.Release, protocol.Archive:
		if out.Delay != 0 {
			return r, invalid("unexpected delay")
		}
	case protocol.Retry, protocol.Defer:
		if out.Delay < 0 {
			return r, invalid("negative delay")
		}
	default:
		return r, invalid("settlement action")
	}
	if len(out.Reason) > 4096 {
		return r, invalid("oversize error")
	}
	digest := sha256.Sum256([]byte(fmt.Sprintf("%s/%d/%s", out.Action, out.Delay, out.Reason)))
	cmd := settleScript.Run(ctx, s.client, s.extra(s.receiptKey(c)), c.ID, c.Generation, c.Token,
		string(out.Action), millis(out.Delay), out.Reason, digest[:], receiptTTL.Milliseconds(), lookup)
	row, err := cmd.StringSlice()
	if err != nil {
		return r, commandError("settle", cmd)
	}
	if len(row) == 1 {
		switch row[0] {
		case "unknown":
			return r, protocol.ErrUnknown
		case "lost":
			return r, protocol.ErrLeaseLost
		case "conflict":
			return r, protocol.ErrConflict
		}
	}
	if len(row) != 3 || (row[0] != "committed" && row[0] != "duplicate") {
		return r, invalid("settle reply")
	}
	due, err := strconv.ParseInt(row[2], 10, 64)
	if err != nil || due < 0 || (row[1] == "retrying") != (due > 0) {
		return r, invalid("settle due")
	}
	switch row[1] {
	case "completed", "retrying", "dead", "ready":
		return protocol.Receipt{Duplicate: row[0] == "duplicate", State: row[1], DueMS: due}, nil
	default:
		return r, invalid("settle state")
	}
}

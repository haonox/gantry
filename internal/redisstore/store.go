// Package redisstore implements Gantry's single-queue Redis v4 protocol.
package redisstore

import (
	"context"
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

func script(parts ...string) *redis.Script {
	read := func(file string) string {
		b, err := scripts.ReadFile("lua/" + file + ".lua")
		if err != nil {
			panic(err)
		}
		return string(b)
	}
	source := read("common")
	for _, part := range parts {
		source += "\n" + read(part)
	}
	return redis.NewScript(source)
}

var (
	enqueueScript = script("enqueue")
	claimScript   = script("claim")
	startScript   = script("start")
	renewScript   = script("renew")
	settleScript  = script("settle")
	statsScript   = script("stats")
	inspectScript = script("job", "inspect")
	cancelScript  = script("job", "cancel")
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
	prefix := "gantry:v4:{" + encode([]byte(namespace)) + ":" + encode([]byte(queue)) + "}:"
	keys := []string{
		"ready", "delayed", "leases", "dead", "bodies", "owners", "phases", "reasons",
		"firstDefer", "previousErrors", "scopes", "fingerprints", "windows",
		"previousAttempts", "previousRecoveries", "previousFailures", "generations", "metadata",
		"bindings", "digests", "expirations",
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

// Preserve the v4 identity, including the original quoting and generation.
// Both names are declared up front for Redis Cluster. Only the new key is written.
func (s *Store) receiptKeys(c protocol.Credential) []string {
	id := sha256.Sum256([]byte(fmt.Sprintf("%q/%d/%q", c.ID, c.Generation, c.Token)))
	keys := make([]string, len(s.keys)+2)
	copy(keys, s.keys)
	keys[len(s.keys)] = s.prefix + fmt.Sprintf("receipt:%x", id)
	keys[len(s.keys)+1] = s.prefix + "receipt:b:" + string(id[:])
	return keys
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
	cmd := settleScript.Run(ctx, s.client, s.receiptKeys(c), c.ID, c.Generation, c.Token,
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

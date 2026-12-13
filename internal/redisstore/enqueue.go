package redisstore

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"

	"github.com/haonox/gantry/internal/protocol"
)

// Length prefixes keep field boundaries unambiguous even for binary payloads.
// The version and field order are part of the persisted deduplication contract.
func digest(domain string, fields ...[]byte) []byte {
	h := sha256.New()
	h.Write([]byte(domain))
	var size [8]byte
	for _, field := range fields {
		binary.BigEndian.PutUint64(size[:], uint64(len(field)))
		h.Write(size[:])
		h.Write(field)
	}
	return h.Sum(nil)
}

func identity(m protocol.Message) (scope, fingerprint []byte) {
	if m.IdempotencyKey == "" {
		return nil, nil
	}
	task := []byte(m.Task)
	scope = digest("scope/v1", task, []byte(m.IdempotencyKey))
	var policy []byte
	for _, n := range []int64{int64(m.MaxAttempts), int64(m.Timeout), int64(m.Delay), int64(m.DeduplicationWindow)} {
		policy = binary.BigEndian.AppendUint64(policy, uint64(n))
	}
	return scope, digest("request/v1", task, m.Payload, policy)
}

func (s *Store) Enqueue(ctx context.Context, m protocol.Message) (string, error) {
	if m.ID == "" || m.Task == "" || m.Timeout <= 0 || m.Delay < 0 || m.MaxAttempts < 1 || m.MaxAttempts > 1<<31-1 ||
		m.DeduplicationWindow < 0 || (m.IdempotencyKey == "") != (m.DeduplicationWindow == 0) {
		return "", invalid("enqueue arguments")
	}
	scope, fp := identity(m)
	row, err := enqueueScript.Run(ctx, s.client, s.keys, m.ID, m.Payload, m.MaxAttempts, millis(m.Delay), m.Task,
		int64(m.Timeout), scope, fp, millis(m.DeduplicationWindow)).StringSlice()
	if err != nil {
		err = writeError("enqueue", err)
		if errors.Is(err, protocol.ErrUnknown) {
			return m.ID, err
		}
		return "", err
	}
	if len(row) == 1 {
		switch row[0] {
		case "conflict":
			return "", protocol.ErrIdempotencyConflict
		case "collision":
			return "", protocol.ErrConflict
		}
	}
	if len(row) != 2 || row[1] == "" || !(row[0] == "created" && row[1] == m.ID || row[0] == "existing" && len(scope) > 0) {
		return "", invalid("enqueue reply")
	}
	return row[1], nil
}

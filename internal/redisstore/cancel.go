package redisstore

import (
	"context"
	"fmt"

	"github.com/haonox/gantry/internal/protocol"
)

func (s *Store) cancelKeys(id string, gen int64) []string {
	return s.extra(fmt.Sprintf("receipt:cancel:%d:%s", gen, id))
}

func (s *Store) Cancel(ctx context.Context, id string, gen int64) (bool, error) {
	cmd := cancelScript.Run(ctx, s.client, s.cancelKeys(id, gen), id, gen, receiptTTL.Milliseconds())
	if cmd.Err() != nil {
		return false, commandError("cancel", cmd)
	}
	switch cmd.Val() {
	case int64(1):
		return true, nil
	case int64(0):
		return false, nil
	case int64(-1):
		return false, protocol.ErrConflict
	default:
		return false, invalid("cancel reply")
	}
}

// Revoked checks only the receipt for this exact grant. A different delivery
// of the same generation may have lost its lease for an unrelated reason.
func (s *Store) Revoked(ctx context.Context, c protocol.Credential) (bool, error) {
	cmd := cancelScript.Run(ctx, s.client, s.cancelKeys(c.ID, c.Generation), c.ID, c.Generation, 0, c.Token)
	if cmd.Err() != nil {
		return false, cmd.Err()
	}
	switch cmd.Val() {
	case int64(1):
		return true, nil
	case int64(0):
		return false, nil
	default:
		return false, invalid("revocation reply")
	}
}

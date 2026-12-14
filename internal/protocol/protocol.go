// Package protocol defines the queue's storage-independent execution contract.
package protocol

import (
	"encoding/json"
	"errors"
	"time"
)

var (
	ErrIdempotencyConflict = errors.New("gantry: idempotency conflict")
	ErrLeaseLost           = errors.New("gantry: lease lost")
	ErrConflict            = errors.New("gantry: conflicting state transition")
	ErrUnknown             = errors.New("gantry: operation outcome unknown")
	ErrUnavailable         = errors.New("gantry: temporary storage failure")
	ErrProtocol            = errors.New("gantry: invalid storage protocol")
)

type Message struct {
	Task                string
	Timeout             time.Duration
	IdempotencyKey      string
	DeduplicationWindow time.Duration
	ID                  string
	Payload             []byte
	MaxAttempts         int
	Delay               time.Duration
}

// Credential identifies one grant on a queue. A token is never shared between claims.
type Credential struct {
	ID         string
	Generation int64
	Token      string
}

type Delivery struct {
	Task        string
	Queue       string
	Timeout     time.Duration
	MaxAttempts int
	CreatedAt   time.Time
	Credential
	Payload    []byte
	Deliveries int64
	Recoveries int
	// SafeUntil is a conservative local bound, measured from before the
	// Claim request. Only a confirmed renewal may extend it.
	SafeUntil time.Time
}

const MaxRenewBatch = 64
const MaxClaimBatch = 32

// DeadRetention is opt-in. Zero disables the corresponding purge rule.
type DeadRetention struct {
	MaxAge  time.Duration
	MaxJobs int
}

// Poll contains either a bounded batch or a Redis-based scheduling hint.
// Wait is negative without a known deadline, zero for an immediate rescan.
type Poll struct {
	Deliveries []*Delivery
	Wait       time.Duration
	Removed    int
	DeadCount  int64 // Before bounded cleanup.
}

type Action string

const (
	Ack     Action = "ack"
	Retry   Action = "retry"
	Archive Action = "archive"
	Release Action = "release"
	Defer   Action = "defer"
)

// Settlement is frozen before the first submission, including any jitter.
type Settlement struct {
	Action Action
	Delay  time.Duration
	Reason string
}

type Receipt struct {
	Duplicate bool
	State     string // completed, retrying, ready or dead
	DueMS     int64  // Original Redis retry time, zero unless retrying.
}

type DeadJob struct {
	ID         string
	Task       string
	Payload    json.RawMessage
	Generation int64
	Attempts   int
	Deliveries int64
	Recoveries int
	Error      string
	FailedAt   time.Time

	// Only the immediately preceding generation is retained.
	PreviousError      string
	PreviousAttempts   int
	PreviousRecoveries int
	PreviousFailedAt   time.Time
}

// SafeDeadline discounts network time and leaves room for cancellation.
func SafeDeadline(sent time.Time, lease time.Duration) time.Time {
	return sent.Add(lease - lease/10)
}

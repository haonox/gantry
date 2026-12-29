package worker

import (
	"context"
	"log/slog"
	"sync/atomic"
	"time"
)

// Runtime is local to one Worker, including across sequential Run calls.
type Runtime struct {
	running, logging             atomic.Bool
	settling, reserved           atomic.Int64
	settleNanos, handlerNanos    atomic.Int64
	submitted, settled, receipts atomic.Uint64
	inflight, executing          atomic.Int64
	claims, empty, renewals      atomic.Uint64
	losses, retries, timeouts    atomic.Uint64
	canceled                     atomic.Uint64
	unknown, removed, dropped    atomic.Uint64
}

type Snapshot struct {
	Running            bool
	Reserved           int64 // Occupied slots, including pending or uncertain claims.
	InFlight           int64
	Settling           int64
	HandlerTime        time.Duration // Cumulative invocation time.
	SettlementTime     time.Duration // Cumulative submission and lookup time.
	SubmissionAttempts uint64
	Confirmed          uint64 // Deliveries with confirmed settlement, including receipt hits.
	ReceiptHits        uint64
	Executing          int64
	Claims             uint64
	EmptyPolls         uint64
	Renewals           uint64
	LeaseLosses        uint64
	Canceled           uint64 // Leased deliveries confirmed canceled before Start.
	StorageRetries     uint64
	HandlerTimeouts    uint64
	Unconfirmed        uint64
	DeadRemoved        uint64
	DroppedLogs        uint64
}

func (r *Runtime) Snapshot() Snapshot {
	return Snapshot{
		Running: r.running.Load(), Reserved: r.reserved.Load(), Settling: r.settling.Load(),
		HandlerTime: time.Duration(r.handlerNanos.Load()), SettlementTime: time.Duration(r.settleNanos.Load()),
		SubmissionAttempts: r.submitted.Load(), Confirmed: r.settled.Load(), ReceiptHits: r.receipts.Load(), InFlight: r.inflight.Load(), Executing: r.executing.Load(),
		Claims: r.claims.Load(), EmptyPolls: r.empty.Load(), Renewals: r.renewals.Load(),
		LeaseLosses: r.losses.Load(), Canceled: r.canceled.Load(), StorageRetries: r.retries.Load(), HandlerTimeouts: r.timeouts.Load(),
		Unconfirmed: r.unknown.Load(), DeadRemoved: r.removed.Load(), DroppedLogs: r.dropped.Load(),
	}
}

type event struct {
	message string
	fields  []any
}

// Never run a user-provided logging handler on the dispatcher, lease loop or
// execution path. The bounded channel carries only explicitly selected fields.
func (s *session) warn(message string, fields ...any) {
	select {
	case s.logs <- event{message, fields}:
	default:
		s.stats.dropped.Add(1)
	}
}

func (s *session) logLoop(logger *slog.Logger) {
	defer s.stats.logging.Store(false)
	for s.live.Err() == nil {
		select {
		case e := <-s.logs:
			s.logEvent(logger, e)
		case <-s.live.Done():
			return
		}
	}
}

// An application-provided observer may panic. Its failure must not terminate
// the process after a job has already produced an external side effect.
func (s *session) logEvent(logger *slog.Logger, e event) {
	defer func() {
		if recover() != nil {
			s.stats.dropped.Add(1)
		}
	}()
	logger.WarnContext(context.Background(), e.message, e.fields...)
}

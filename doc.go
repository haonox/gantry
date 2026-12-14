// Package gantry runs typed background jobs on Redis.
//
// Use [Define] to give a JSON payload type a stable task name. Producers
// submit jobs with [Task.Enqueue] or [Task.EnqueueWith]. Consumers register
// typed handlers with [Task.Handle] and pass them to [NewWorker]. Each worker
// serves one queue. All workers on the queue should handle the same task names.
//
// Delivery is at least once. Handlers should respect context cancellation and
// make external effects idempotent. An enqueue idempotency key deduplicates
// producer requests within a namespace, queue and task. It cannot prevent a
// handler from repeating an external operation after a crash.
//
// The application owns the Redis client and closes it after workers stop.
package gantry

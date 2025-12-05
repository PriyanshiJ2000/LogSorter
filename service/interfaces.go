package service

import (
	"context"
	"logSorter/domain"
)

// TaskPool abstracts async task execution (for DI and testability).
// Implementations should be thread-safe.
type TaskPool interface {
	// Enqueue adds a task to the pool. Returns error if queue is full or pool is stopped.
	// Non-blocking: returns immediately if queue is full.
	Enqueue(task func()) error

	// Stop gracefully shuts down the pool, draining remaining tasks.
	Stop(ctx context.Context)
}

// BlockingTaskPool extends TaskPool with blocking enqueue capability.
type BlockingTaskPool interface {
	TaskPool

	// EnqueueBlocking adds a task to the pool, blocking if queue is full.
	// Returns when task is enqueued, pool is stopped, or context is cancelled.
	EnqueueBlocking(ctx context.Context, task func()) error
}

// SegmentStore abstracts segment storage and merging (for DI and testability).
// Implementations must be thread-safe.
type SegmentStore interface {
	// AddSegment adds a sorted segment to the store.
	AddSegment(segment *SortedSegment)

	// Drain performs k-way merge and returns all logs in sorted order.
	// After Drain, the store is empty.
	Drain() []domain.Log
}

// Comparator defines how logs should be compared for sorting.
// Must be consistent: if Less(a,b) then !Less(b,a).
type Comparator interface {
	Less(a, b domain.Log) bool
}

// ShardSelector determines which shard a log belongs to.
// Should provide good distribution for performance.
type ShardSelector interface {
	SelectShard(log domain.Log, shardCount int) int
}

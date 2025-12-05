package service

import (
	"context"
	"logSorter/domain"
	"sort"
	"sync"
	"sync/atomic"
)

// Shard is a partition of the log buffer to reduce lock contention.
// Each shard maintains its own buffer and flushes independently.
type Shard struct {
	mu         sync.Mutex
	buffer     []domain.Log
	capacity   int
	pool       TaskPool     // Interface for testability
	store      SegmentStore // Interface for testability
	comparator Comparator   // Pluggable sorting strategy
	pending    atomic.Int64 // Track in-flight async operations
	done       chan struct{}
}

func NewShard(capacity int, pool TaskPool, store SegmentStore, comparator Comparator) *Shard {
	return &Shard{
		buffer:     make([]domain.Log, 0, capacity),
		capacity:   capacity,
		pool:       pool,
		store:      store,
		comparator: comparator,
		done:       make(chan struct{}, 1), // Buffered to avoid blocking
	}
}

// Append adds a log to the shard buffer. Returns error if flush fails.
func (s *Shard) Append(log domain.Log) error {
	s.mu.Lock()
	s.buffer = append(s.buffer, log)
	shouldFlush := len(s.buffer) >= s.capacity
	s.mu.Unlock()

	// Only flush when buffer is full (async for better throughput)
	if shouldFlush {
		return s.FlushAsync()
	}
	return nil
}

// FlushAsync submits the current buffer for async sorting.
// Returns error if the task cannot be enqueued (queue full or pool stopped).
func (s *Shard) FlushAsync() error {
	s.mu.Lock()
	if len(s.buffer) == 0 {
		s.mu.Unlock()
		return nil
	}

	logs := make([]domain.Log, len(s.buffer))
	copy(logs, s.buffer)
	s.buffer = s.buffer[:0]
	s.mu.Unlock()

	// Track pending operation BEFORE enqueue to avoid race
	s.pending.Add(1)

	err := s.pool.Enqueue(func() {
		defer s.decrementPending()
		s.sortAndStore(logs)
	})

	if err != nil {
		// Enqueue failed - decrement pending and restore buffer
		s.pending.Add(-1)
		s.mu.Lock()
		s.buffer = append(logs, s.buffer...) // Prepend failed logs
		s.mu.Unlock()
		return err
	}

	return nil
}

// FlushSync synchronously sorts and stores the current buffer.
func (s *Shard) FlushSync() {
	s.mu.Lock()
	if len(s.buffer) == 0 {
		s.mu.Unlock()
		return
	}

	logs := make([]domain.Log, len(s.buffer))
	copy(logs, s.buffer)
	s.buffer = s.buffer[:0]
	s.mu.Unlock()

	s.sortAndStore(logs)
}

// decrementPending decrements the pending counter and signals if zero.
func (s *Shard) decrementPending() {
	if s.pending.Add(-1) == 0 {
		// Signal that all pending operations are done (non-blocking)
		select {
		case s.done <- struct{}{}:
		default:
		}
	}
}

// WaitPending blocks until all pending async operations complete.
func (s *Shard) WaitPending() {
	if s.pending.Load() == 0 {
		return
	}
	<-s.done
}

// WaitPendingWithContext blocks until pending operations complete or context is cancelled.
func (s *Shard) WaitPendingWithContext(ctx context.Context) error {
	if s.pending.Load() == 0 {
		return nil
	}
	select {
	case <-s.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// HasPending returns true if there are in-flight async operations.
func (s *Shard) HasPending() bool {
	return s.pending.Load() > 0
}

func (s *Shard) sortAndStore(logs []domain.Log) {
	s.sortLogs(logs)
	seg := &SortedSegment{
		logs: logs,
		pos:  0,
	}
	s.store.AddSegment(seg)
}

func (s *Shard) sortLogs(logs []domain.Log) {
	cmp := s.comparator
	sort.Slice(logs, func(i, j int) bool {
		return cmp.Less(logs[i], logs[j])
	})
}

package service

import (
	"context"
	"logSorter/domain"
	"sync"
	"sync/atomic"
)

// LogSorterService defines the interface for sorting logs at scale.
type LogSorterService interface {
	// Sort adds a log entry for sorting. Thread-safe.
	Sort(ctx context.Context, logEntry domain.Log) error

	// FlushSync synchronously flushes all shard buffers.
	FlushSync()

	// FlushAsync asynchronously flushes all shard buffers.
	FlushAsync() error

	// Close gracefully shuts down the service.
	Close(ctx context.Context) error

	// GetSorted returns all logs in sorted order.
	// Waits for all pending operations to complete.
	GetSorted() []domain.Log

	// GetSortedWithContext returns all logs in sorted order with context support.
	GetSortedWithContext(ctx context.Context) ([]domain.Log, error)
}

type logSorterService struct {
	mu            sync.RWMutex
	shards        []*Shard
	store         SegmentStore
	pool          TaskPool
	shardSelector ShardSelector
	config        *domain.Config
	closed        atomic.Bool
}

// Options allows customizing the LogSorterService dependencies.
type Options struct {
	Pool          TaskPool
	Store         SegmentStore
	Comparator    Comparator
	ShardSelector ShardSelector
}

// NewLogSorterService creates a new LogSorterService with default dependencies.
func NewLogSorterService(config *domain.Config) (LogSorterService, error) {
	return NewLogSorterServiceWithOptions(config, Options{})
}

// NewLogSorterServiceWithOptions creates a new LogSorterService with custom dependencies (for DI/testing).
func NewLogSorterServiceWithOptions(config *domain.Config, opts Options) (LogSorterService, error) {
	if err := config.Validate(); err != nil {
		return nil, err
	}

	// Use provided dependencies or create defaults
	comparator := opts.Comparator
	if comparator == nil {
		comparator = NewComparator(config.SortKey)
	}

	pool := opts.Pool
	if pool == nil {
		pool = NewWorkerPool(config.WorkerCount, config.WorkerQueueSize)
	}

	store := opts.Store
	if store == nil {
		store = NewMergeManager(comparator)
	}

	shardSelector := opts.ShardSelector
	if shardSelector == nil {
		shardSelector = &TimestampShardSelector{}
	}

	shards := make([]*Shard, config.ShardCount)
	for i := 0; i < config.ShardCount; i++ {
		shards[i] = NewShard(config.ShardCapacity, pool, store, comparator)
	}

	return &logSorterService{
		config:        config,
		store:         store,
		pool:          pool,
		shards:        shards,
		shardSelector: shardSelector,
	}, nil
}

func (h *logSorterService) shardForLog(logEntry domain.Log) *Shard {
	idx := h.shardSelector.SelectShard(logEntry, h.config.ShardCount)
	return h.shards[idx]
}

// Sort adds a log entry for sorting.
// Returns error if service is closed or if the queue is full.
func (h *logSorterService) Sort(ctx context.Context, logEntry domain.Log) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
	}

	if h.closed.Load() {
		return domain.ErrServiceClosed
	}

	shard := h.shardForLog(logEntry)
	return shard.Append(logEntry)
}

// Close gracefully shuts down the service.
// Flushes all buffers and waits for pending operations.
func (h *logSorterService) Close(ctx context.Context) error {
	if h.closed.Swap(true) {
		// Already closed
		return nil
	}

	// Flush all shards synchronously
	for _, sh := range h.shards {
		sh.FlushSync()
	}

	// Wait for any in-flight async operations
	h.waitForPending(ctx)

	h.pool.Stop(ctx)
	return nil
}

// GetSorted returns all logs in sorted order.
// Blocks until all pending operations complete.
func (h *logSorterService) GetSorted() []domain.Log {
	logs, _ := h.GetSortedWithContext(context.Background())
	return logs
}

// GetSortedWithContext returns all logs in sorted order with context support.
func (h *logSorterService) GetSortedWithContext(ctx context.Context) ([]domain.Log, error) {
	h.mu.RLock()
	shards := h.shards
	h.mu.RUnlock()

	// Flush all current buffers synchronously
	for _, sh := range shards {
		sh.FlushSync()
	}

	// Wait for all pending async operations to complete
	if err := h.waitForPending(ctx); err != nil {
		return nil, err
	}

	return h.store.Drain(), nil
}

// waitForPending waits for all in-flight async operations across all shards.
func (h *logSorterService) waitForPending(ctx context.Context) error {
	for _, sh := range h.shards {
		if err := sh.WaitPendingWithContext(ctx); err != nil {
			return err
		}
	}
	return nil
}

// FlushSync synchronously flushes all shard buffers.
func (h *logSorterService) FlushSync() {
	h.mu.RLock()
	shards := h.shards
	h.mu.RUnlock()

	for _, sh := range shards {
		sh.FlushSync()
	}
}

// FlushAsync asynchronously flushes all shard buffers.
// Returns error if any shard fails to enqueue its flush task.
func (h *logSorterService) FlushAsync() error {
	h.mu.RLock()
	shards := h.shards
	h.mu.RUnlock()

	var firstErr error
	for _, sh := range shards {
		if err := sh.FlushAsync(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

package service

import (
	"context"
	"logSorter/domain"
	"sync"
	"testing"
	"time"
)

func TestLogSorterService_SortAndGet(t *testing.T) {
	config := &domain.Config{
		SortKey:         domain.SortKeyTimestamp,
		ShardCount:      4,
		ShardCapacity:   10,
		WorkerCount:     2,
		WorkerQueueSize: 100,
	}

	sorter, err := NewLogSorterService(config)
	if err != nil {
		t.Fatalf("Failed to create sorter: %v", err)
	}

	ctx := context.Background()
	now := time.Now()

	// Insert logs out of order
	logs := []domain.Log{
		{ID: "3", Timestamp: now.Add(2 * time.Second), Seq: 3},
		{ID: "1", Timestamp: now, Seq: 1},
		{ID: "2", Timestamp: now.Add(1 * time.Second), Seq: 2},
	}

	for _, log := range logs {
		if err := sorter.Sort(ctx, log); err != nil {
			t.Fatalf("Sort failed: %v", err)
		}
	}

	sorted := sorter.GetSorted()

	// Verify sorted order
	if len(sorted) != 3 {
		t.Fatalf("Expected 3 logs, got %d", len(sorted))
	}

	for i := 0; i < len(sorted)-1; i++ {
		if sorted[i].Timestamp.After(sorted[i+1].Timestamp) {
			t.Errorf("Logs not sorted: %v > %v", sorted[i].Timestamp, sorted[i+1].Timestamp)
		}
	}

	if err := sorter.Close(ctx); err != nil {
		t.Errorf("Close failed: %v", err)
	}
}

func TestLogSorterService_ConcurrentSort(t *testing.T) {
	config := &domain.Config{
		SortKey:         domain.SortKeyTimestamp,
		ShardCount:      8,
		ShardCapacity:   100,
		WorkerCount:     4,
		WorkerQueueSize: 1000,
	}

	sorter, err := NewLogSorterService(config)
	if err != nil {
		t.Fatalf("Failed to create sorter: %v", err)
	}

	ctx := context.Background()
	now := time.Now()
	numGoroutines := 10
	logsPerGoroutine := 100

	var wg sync.WaitGroup
	for g := 0; g < numGoroutines; g++ {
		wg.Add(1)
		go func(goroutineID int) {
			defer wg.Done()
			for i := 0; i < logsPerGoroutine; i++ {
				log := domain.Log{
					ID:        "log",
					Timestamp: now.Add(time.Duration(i) * time.Millisecond),
					Seq:       goroutineID*logsPerGoroutine + i,
				}
				_ = sorter.Sort(ctx, log)
			}
		}(g)
	}

	wg.Wait()

	sorted := sorter.GetSorted()
	expectedCount := numGoroutines * logsPerGoroutine

	if len(sorted) != expectedCount {
		t.Errorf("Expected %d logs, got %d", expectedCount, len(sorted))
	}

	// Verify sorted order
	for i := 0; i < len(sorted)-1; i++ {
		if sorted[i].Timestamp.After(sorted[i+1].Timestamp) {
			t.Errorf("Logs not sorted at index %d", i)
			break
		}
	}

	if err := sorter.Close(ctx); err != nil {
		t.Errorf("Close failed: %v", err)
	}
}

func TestLogSorterService_ClosedServiceRejectsSort(t *testing.T) {
	config := domain.DefaultConfig()
	sorter, _ := NewLogSorterService(config)

	ctx := context.Background()

	// Close the service
	_ = sorter.Close(ctx)

	// Try to sort after close
	err := sorter.Sort(ctx, domain.Log{ID: "test"})
	if err != domain.ErrServiceClosed {
		t.Errorf("Expected ErrServiceClosed, got %v", err)
	}
}

func TestLogSorterService_ContextCancellation(t *testing.T) {
	config := domain.DefaultConfig()
	sorter, _ := NewLogSorterService(config)

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // Cancel immediately

	err := sorter.Sort(ctx, domain.Log{ID: "test"})
	if err != context.Canceled {
		t.Errorf("Expected context.Canceled, got %v", err)
	}

	_ = sorter.Close(context.Background())
}

func TestLogSorterService_LevelComparator(t *testing.T) {
	config := &domain.Config{
		SortKey:         domain.SortKeyLevel,
		ShardCount:      4,
		ShardCapacity:   10,
		WorkerCount:     2,
		WorkerQueueSize: 100,
	}

	sorter, err := NewLogSorterService(config)
	if err != nil {
		t.Fatalf("Failed to create sorter: %v", err)
	}

	ctx := context.Background()
	now := time.Now()

	// Insert logs with different levels
	logs := []domain.Log{
		{ID: "1", Timestamp: now, Seq: 1, Level: domain.LevelDebug},
		{ID: "2", Timestamp: now, Seq: 2, Level: domain.LevelError},
		{ID: "3", Timestamp: now, Seq: 3, Level: domain.LevelInfo},
		{ID: "4", Timestamp: now, Seq: 4, Level: domain.LevelWarn},
	}

	for _, log := range logs {
		_ = sorter.Sort(ctx, log)
	}

	sorted := sorter.GetSorted()

	// Should be sorted by severity: Error > Warn > Info > Debug
	expectedOrder := []domain.Level{domain.LevelError, domain.LevelWarn, domain.LevelInfo, domain.LevelDebug}
	for i, expected := range expectedOrder {
		if sorted[i].Level != expected {
			t.Errorf("Position %d: expected %s, got %s", i, expected, sorted[i].Level)
		}
	}

	_ = sorter.Close(ctx)
}

// MockTaskPool for testing error scenarios
type MockTaskPool struct {
	enqueueErr error
	tasks      []func()
	mu         sync.Mutex
}

func (m *MockTaskPool) Enqueue(task func()) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.enqueueErr != nil {
		return m.enqueueErr
	}
	m.tasks = append(m.tasks, task)
	// Execute synchronously for testing
	task()
	return nil
}

func (m *MockTaskPool) Stop(ctx context.Context) {}

func TestShard_FlushAsyncError(t *testing.T) {
	mockPool := &MockTaskPool{enqueueErr: domain.ErrQueueFull}
	mockStore := NewMergeManager(&TimestampComparator{})

	shard := NewShard(2, mockPool, mockStore, &TimestampComparator{})

	// Add logs to fill buffer
	_ = shard.Append(domain.Log{ID: "1"})
	err := shard.Append(domain.Log{ID: "2"}) // This triggers flush

	if err != domain.ErrQueueFull {
		t.Errorf("Expected ErrQueueFull, got %v", err)
	}

	// Verify logs were restored to buffer (not lost)
	shard.FlushSync()
	result := mockStore.Drain()
	if len(result) != 2 {
		t.Errorf("Expected 2 logs (restored), got %d", len(result))
	}
}

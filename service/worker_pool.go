package service

import (
	"context"
	"logSorter/domain"
	"sync"
	"sync/atomic"
)

// WorkerPool manages a pool of worker goroutines for async task execution.
// It provides graceful shutdown with task draining.
type WorkerPool struct {
	wg          sync.WaitGroup
	workerCount int
	taskCh      chan func()
	stopCh      chan struct{}
	stopOnce    sync.Once
	stopped     atomic.Bool
}

func NewWorkerPool(workerCount int, queueSize int) *WorkerPool {
	w := &WorkerPool{
		workerCount: workerCount,
		taskCh:      make(chan func(), queueSize),
		stopCh:      make(chan struct{}),
	}

	for i := 0; i < workerCount; i++ {
		w.startWorker()
	}
	return w
}

func (w *WorkerPool) startWorker() {
	w.wg.Add(1)
	go func() {
		defer w.wg.Done()
		for {
			select {
			case task, ok := <-w.taskCh:
				if !ok {
					// Channel closed - exit
					return
				}
				w.safeExecute(task)
			case <-w.stopCh:
				// Stop signal received - drain remaining tasks then exit
				w.drainTasks()
				return
			}
		}
	}()
}

// drainTasks processes remaining tasks in the queue after stop signal.
// Uses non-blocking receive to avoid race with other workers.
func (w *WorkerPool) drainTasks() {
	for {
		select {
		case task, ok := <-w.taskCh:
			if !ok {
				return
			}
			w.safeExecute(task)
		default:
			return
		}
	}
}

// safeExecute runs a task with panic recovery to prevent worker crashes.
func (w *WorkerPool) safeExecute(task func()) {
	defer func() {
		if r := recover(); r != nil {
			// In production: log the panic
			// For now, just recover and continue
		}
	}()
	task()
}

// Stop gracefully shuts down the worker pool.
// It signals workers to stop, waits for them to drain tasks,
// and respects the context timeout.
func (w *WorkerPool) Stop(ctx context.Context) {
	w.stopOnce.Do(func() {
		w.stopped.Store(true)
		close(w.stopCh)

		// Wait with context timeout
		done := make(chan struct{})
		go func() {
			w.wg.Wait()
			close(done)
		}()

		select {
		case <-done:
			// All workers finished gracefully
		case <-ctx.Done():
			// Context cancelled - workers will exit eventually
			// In production, consider force-closing taskCh here
		}
	})
}

// Enqueue adds a task to the worker pool queue.
// Returns ErrWorkerPoolStopped if pool is stopping.
// Returns ErrQueueFull if the queue is at capacity (non-blocking).
func (w *WorkerPool) Enqueue(task func()) error {
	if w.stopped.Load() {
		return domain.ErrWorkerPoolStopped
	}

	select {
	case w.taskCh <- task:
		return nil
	case <-w.stopCh:
		return domain.ErrWorkerPoolStopped
	default:
		return domain.ErrQueueFull
	}
}

// EnqueueBlocking adds a task to the worker pool queue.
// Blocks if queue is full until space is available or pool stops.
func (w *WorkerPool) EnqueueBlocking(ctx context.Context, task func()) error {
	if w.stopped.Load() {
		return domain.ErrWorkerPoolStopped
	}

	select {
	case w.taskCh <- task:
		return nil
	case <-w.stopCh:
		return domain.ErrWorkerPoolStopped
	case <-ctx.Done():
		return ctx.Err()
	}
}

// QueueLength returns the current number of pending tasks.
func (w *WorkerPool) QueueLength() int {
	return len(w.taskCh)
}

// IsStopped returns true if the pool has been stopped.
func (w *WorkerPool) IsStopped() bool {
	return w.stopped.Load()
}

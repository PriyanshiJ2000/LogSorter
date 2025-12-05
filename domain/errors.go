package domain

import (
	"errors"
	"fmt"
)

// Sentinel errors for the log sorter service.
var (
	ErrInvalidConfig     = errors.New("invalid configuration")
	ErrInvalidSortKey    = errors.New("invalid sort key")
	ErrServiceClosed     = errors.New("service is closed")
	ErrWorkerPoolStopped = errors.New("worker pool is stopped")
	ErrQueueFull         = errors.New("task queue is full")
)

// NewErrInvalidConfig creates a new invalid configuration error with details.
func NewErrInvalidConfig(msg string) error {
	return fmt.Errorf("%w: %s", ErrInvalidConfig, msg)
}

// NewErrInvalidSortKey creates a new invalid sort key error with details.
func NewErrInvalidSortKey(msg string) error {
	return fmt.Errorf("%w: %s", ErrInvalidSortKey, msg)
}

// IsRetryable returns true if the error is transient and operation can be retried.
func IsRetryable(err error) bool {
	return errors.Is(err, ErrQueueFull)
}

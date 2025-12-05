package main

import (
	"context"
	"fmt"
	"logSorter/domain"
	"logSorter/service"
	"time"
)

func main() {
	config := domain.DefaultConfig()

	sorter, err := service.NewLogSorterService(config)
	if err != nil {
		panic(err)
	}

	// Use context with timeout for graceful cancellation
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Example: Generate sample logs with various timestamps
	now := time.Now()
	logs := []domain.Log{
		{ID: "1", Timestamp: now.Add(-5 * time.Second), Seq: 1, Message: "Application started", Level: domain.LevelInfo},
		{ID: "2", Timestamp: now.Add(-4 * time.Second), Seq: 2, Message: "Debug trace", Level: domain.LevelDebug},
		{ID: "3", Timestamp: now.Add(-3 * time.Second), Seq: 3, Message: "Database connection failed", Level: domain.LevelError},
		{ID: "4", Timestamp: now.Add(-2 * time.Second), Seq: 4, Message: "Retrying connection", Level: domain.LevelWarn},
		{ID: "5", Timestamp: now.Add(-1 * time.Second), Seq: 5, Message: "Connection restored", Level: domain.LevelInfo},
		{ID: "6", Timestamp: now, Seq: 6, Message: "Processing request", Level: domain.LevelDebug},
	}

	// Sort logs - handles backpressure via error return
	for _, log := range logs {
		if err := sorter.Sort(ctx, log); err != nil {
			if domain.IsRetryable(err) {
				// Queue full - could implement retry with backoff
				fmt.Printf("Warning: queue full, retrying: %v\n", err)
				time.Sleep(10 * time.Millisecond)
				_ = sorter.Sort(ctx, log) // Retry once
			} else {
				fmt.Printf("Error sorting log: %v\n", err)
			}
		}
	}

	// Get sorted results - waits for all async operations to complete
	sorted, err := sorter.GetSortedWithContext(ctx)
	if err != nil {
		fmt.Printf("Error getting sorted logs: %v\n", err)
		return
	}

	fmt.Println("Sorted logs (by timestamp):")
	fmt.Println("----------------------------")
	for _, log := range sorted {
		fmt.Printf("[%s] %-5s: %s\n",
			log.Timestamp.Format("15:04:05.000"),
			log.Level,
			log.Message)
	}

	// Graceful shutdown with timeout
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer shutdownCancel()

	if err := sorter.Close(shutdownCtx); err != nil {
		fmt.Printf("Error closing sorter: %v\n", err)
	}
}

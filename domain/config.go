package domain

type Config struct {
	SortKey         SortKey
	ShardCount      int
	ShardCapacity   int
	WorkerCount     int
	WorkerQueueSize int
}

type SortKey string

const (
	SortKeyTimestamp SortKey = "timestamp"
	SortKeyLevel     SortKey = "level"
)

func (c *Config) Validate() error {
	if c.ShardCount <= 0 {
		return NewErrInvalidConfig("shard count must be positive")
	}
	if c.ShardCapacity <= 0 {
		return NewErrInvalidConfig("shard capacity must be positive")
	}
	if c.WorkerCount <= 0 {
		return NewErrInvalidConfig("worker count must be positive")
	}
	if c.WorkerQueueSize <= 0 {
		return NewErrInvalidConfig("worker queue size must be positive")
	}
	if c.SortKey == "" {
		return ErrInvalidSortKey
	}
	return nil
}

// DefaultConfig returns a config with sensible defaults
func DefaultConfig() *Config {
	return &Config{
		SortKey:         SortKeyTimestamp,
		ShardCount:      16,
		ShardCapacity:   1000,
		WorkerCount:     4,
		WorkerQueueSize: 100,
	}
}

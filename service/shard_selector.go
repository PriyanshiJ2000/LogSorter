package service

import "logSorter/domain"

// TimestampShardSelector selects shard based on timestamp
type TimestampShardSelector struct{}

func (s *TimestampShardSelector) SelectShard(log domain.Log, shardCount int) int {
	return int(log.Timestamp.Unix() % int64(shardCount))
}

// RoundRobinShardSelector distributes logs evenly using sequence number
type RoundRobinShardSelector struct{}

func (s *RoundRobinShardSelector) SelectShard(log domain.Log, shardCount int) int {
	return log.Seq % shardCount
}

// LoggerShardSelector groups logs by logger name
type LoggerShardSelector struct{}

func (s *LoggerShardSelector) SelectShard(log domain.Log, shardCount int) int {
	if log.Logger == "" {
		return 0
	}
	hash := 0
	for _, c := range log.Logger {
		hash = 31*hash + int(c)
	}
	if hash < 0 {
		hash = -hash
	}
	return hash % shardCount
}

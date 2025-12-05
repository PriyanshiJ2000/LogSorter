package service

import "logSorter/domain"

// TimestampComparator sorts logs by timestamp, then by sequence number
type TimestampComparator struct{}

func (c *TimestampComparator) Less(a, b domain.Log) bool {
	if a.Timestamp.Equal(b.Timestamp) {
		return a.Seq < b.Seq
	}
	return a.Timestamp.Before(b.Timestamp)
}

// LevelComparator sorts logs by level severity (Error > Warn > Info > Debug)
type LevelComparator struct{}

var levelPriority = map[domain.Level]int{
	domain.LevelError: 0,
	domain.LevelWarn:  1,
	domain.LevelInfo:  2,
	domain.LevelDebug: 3,
}

func (c *LevelComparator) Less(a, b domain.Log) bool {
	pa, pb := levelPriority[a.Level], levelPriority[b.Level]
	if pa == pb {
		if a.Timestamp.Equal(b.Timestamp) {
			return a.Seq < b.Seq
		}
		return a.Timestamp.Before(b.Timestamp)
	}
	return pa < pb
}

// NewComparator creates the appropriate comparator based on sort key
func NewComparator(sortKey domain.SortKey) Comparator {
	switch sortKey {
	case domain.SortKeyLevel:
		return &LevelComparator{}
	default:
		return &TimestampComparator{}
	}
}

package service

import (
	"container/heap"
	"logSorter/domain"
	"sync"
)

// SortedSegment represents a sorted slice of logs with a cursor for k-way merge
type SortedSegment struct {
	logs []domain.Log
	pos  int
}

func (s *SortedSegment) hasNext() bool {
	return s.pos < len(s.logs)
}

func (s *SortedSegment) next() domain.Log {
	v := s.logs[s.pos]
	s.pos++
	return v
}

// HeapItem wraps a segment for the min-heap
type HeapItem struct {
	seg   *SortedSegment
	log   domain.Log
	index int
}

// MergeHeap implements heap.Interface for k-way merge
type MergeHeap struct {
	items      []*HeapItem
	comparator Comparator
}

func (h *MergeHeap) Len() int {
	return len(h.items)
}

func (h *MergeHeap) Less(i, j int) bool {
	return h.comparator.Less(h.items[i].log, h.items[j].log)
}

func (h *MergeHeap) Swap(i, j int) {
	h.items[i], h.items[j] = h.items[j], h.items[i]
	h.items[i].index = i
	h.items[j].index = j
}

func (h *MergeHeap) Push(x interface{}) {
	item := x.(*HeapItem)
	item.index = len(h.items)
	h.items = append(h.items, item)
}

func (h *MergeHeap) Pop() interface{} {
	old := h.items
	n := len(old)
	item := old[n-1]
	old[n-1] = nil
	item.index = -1
	h.items = old[:n-1]
	return item
}

// MergeManager handles k-way merge of sorted segments
// Implements SegmentStore interface
type MergeManager struct {
	mu         sync.Mutex
	heap       *MergeHeap
	comparator Comparator
}

func NewMergeManager(comparator Comparator) *MergeManager {
	h := &MergeHeap{
		items:      make([]*HeapItem, 0),
		comparator: comparator,
	}
	heap.Init(h)
	return &MergeManager{
		heap:       h,
		comparator: comparator,
	}
}

// AddSegment adds a new sorted segment to the merge manager
func (m *MergeManager) AddSegment(segment *SortedSegment) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if !segment.hasNext() {
		return
	}

	item := &HeapItem{
		seg: segment,
		log: segment.next(),
	}
	heap.Push(m.heap, item)
}

// Drain performs k-way merge and returns all logs in sorted order
func (m *MergeManager) Drain() []domain.Log {
	m.mu.Lock()
	defer m.mu.Unlock()

	result := make([]domain.Log, 0)

	for m.heap.Len() > 0 {
		item := heap.Pop(m.heap).(*HeapItem)
		result = append(result, item.log)

		if item.seg.hasNext() {
			item.log = item.seg.next()
			heap.Push(m.heap, item)
		}
	}

	return result
}

// Size returns the number of segments currently in the merge manager
func (m *MergeManager) Size() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.heap.Len()
}

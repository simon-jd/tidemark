// Package iterator merges sorted internal-key streams without materializing
// their contents. Key and Value are valid until the next call to Next.
package iterator

import (
	"container/heap"

	"github.com/simon-jd/tidemark/engine/internal/ikey"
)

type Source interface {
	Valid() bool
	Key() []byte
	Value() []byte
	Next()
	Err() error
}
type sources []Source

func (h sources) Len() int           { return len(h) }
func (h sources) Less(i, j int) bool { return ikey.Compare(h[i].Key(), h[j].Key()) < 0 }
func (h sources) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *sources) Push(v any)        { *h = append(*h, v.(Source)) }
func (h *sources) Pop() any {
	last := len(*h) - 1
	s := (*h)[last]
	(*h)[last] = nil
	*h = (*h)[:last]
	return s
}

type Merging struct {
	heap sources
	err  error
}

func Merge(inputs ...Source) *Merging {
	m := &Merging{}
	for _, s := range inputs {
		if s.Err() != nil {
			m.err = s.Err()
			return m
		}
		if s.Valid() {
			m.heap = append(m.heap, s)
		}
	}
	heap.Init(&m.heap)
	return m
}
func (m *Merging) Valid() bool   { return m.err == nil && len(m.heap) > 0 }
func (m *Merging) Err() error    { return m.err }
func (m *Merging) Key() []byte   { return m.heap[0].Key() }
func (m *Merging) Value() []byte { return m.heap[0].Value() }
func (m *Merging) Next() {
	s := m.heap[0]
	s.Next()
	if s.Err() != nil {
		m.err = s.Err()
		return
	}
	if s.Valid() {
		heap.Fix(&m.heap, 0)
	} else {
		heap.Pop(&m.heap)
	}
}

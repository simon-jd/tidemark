// Package memtable provides a single-writer skip list. Its owner serializes
// access while the table is mutable. A sealed table is safe for shared reads.
package memtable

import (
	"bytes"
	"math/bits"

	"github.com/simon-jd/tidemark/engine/internal/ikey"
)

const maxHeight = 16

type node struct {
	key, value []byte
	next       []*node
}

type Table struct {
	head         node
	height, size int
	rng          uint64
}

func New() *Table {
	return &Table{head: node{next: make([]*node, maxHeight)}, height: 1, rng: 0x8f752c0123456789}
}

// An independent deterministic stream keeps the layout independent of clocks.
func (s *Table) randomHeight() int {
	x := s.rng
	x ^= x << 13
	x ^= x >> 7
	x ^= x << 17
	s.rng = x
	return min(maxHeight, 1+bits.TrailingZeros64(x)/2)
}

func (s *Table) lowerBound(target []byte, prev *[maxHeight]*node) *node {
	n := &s.head
	for level := s.height - 1; level >= 0; level-- {
		for next := n.next[level]; next != nil && ikey.Compare(next.key, target) < 0; next = n.next[level] {
			n = next
		}
		if prev != nil {
			prev[level] = n
		}
	}
	return n.next[0]
}

// Add takes ownership of key and value. The caller supplies unique versions.
func (s *Table) Add(key, value []byte) {
	var prev [maxHeight]*node
	s.lowerBound(key, &prev)
	h := s.randomHeight()
	for s.height < h {
		prev[s.height] = &s.head
		s.height++
	}
	n := &node{key: key, value: value, next: make([]*node, h)}
	for i, p := range prev[:h] {
		n.next[i] = p.next[i]
		p.next[i] = n
	}
	s.size += len(key) + len(value) + 72 + h*8
}

// Bytes is the approximate resident footprint used to trigger a flush.
func (s *Table) Bytes() int { return s.size }

// Lookup expects an internal seek key. A nil key means there is no version
// visible at this sequence. A delete is returned as an ordinary internal key.
func (s *Table) Lookup(target []byte) (key, value []byte) {
	n := s.lowerBound(target, nil)
	if n == nil || !bytes.Equal(ikey.User(n.key), ikey.User(target)) {
		return nil, nil
	}
	return n.key, n.value
}

// Seek starts at the first internal key >= target, or at the head for nil.
func (s *Table) Seek(target []byte) *Iterator {
	n := s.head.next[0]
	if target != nil {
		n = s.lowerBound(target, nil)
	}
	return &Iterator{n}
}

type Iterator struct{ n *node }

func (it *Iterator) Valid() bool   { return it.n != nil }
func (it *Iterator) Key() []byte   { return it.n.key }
func (it *Iterator) Value() []byte { return it.n.value }
func (it *Iterator) Next()         { it.n = it.n.next[0] }
func (it *Iterator) Err() error    { return nil }

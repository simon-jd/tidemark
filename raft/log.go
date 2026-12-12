package raft

import "fmt"

// log holds a checkpoint and the contiguous suffix after it. Slices already
// handed to a transport must never be reused when a suffix is replaced.
type log struct {
	base    Snapshot
	entries []Entry
}

func (l *log) last() uint64 { return l.base.Index + uint64(len(l.entries)) }
func (l *log) term(i uint64) (uint64, bool) {
	if i == l.base.Index {
		return l.base.Term, true
	}
	if i < l.base.Index || i > l.last() {
		return 0, false
	}
	return l.entries[i-l.base.Index-1].Term, true
}
func (l *log) lastTerm() uint64 { t, _ := l.term(l.last()); return t }
func (l *log) rangeAt(from, to uint64) []Entry {
	if to < from {
		return nil
	}
	a, b := from-l.base.Index-1, to-l.base.Index
	return l.entries[a:b:b]
}

func (l *log) validate(h HardState, applied uint64) error {
	if (l.base.Index == 0) != (l.base.Term == 0) || l.base.Index > applied || applied > h.Commit || h.Commit > l.last() || l.last() < l.base.Index {
		return fmt.Errorf("raft: invalid snapshot, applied, commit, last: %d %d %d %d", l.base.Index, applied, h.Commit, l.last())
	}
	prev := l.base.Term
	for i, e := range l.entries {
		if e.Index != l.base.Index+1+uint64(i) || e.Term == 0 || e.Term < prev || e.Kind > EntryConfig {
			return fmt.Errorf("raft: invalid entry at offset %d", i)
		}
		prev = e.Term
	}
	if prev > h.Term || h.Term == 0 && h.Vote != 0 {
		return fmt.Errorf("raft: invalid hard state %+v", h)
	}
	return nil
}

// Term includes the term at the checkpoint boundary itself.
func (n *Node) Term(index uint64) (uint64, bool) { return n.log.term(index) }

// Entry returns an immutable view of an uncompacted entry.
func (n *Node) Entry(index uint64) (Entry, bool) {
	if index <= n.log.base.Index || index > n.log.last() {
		return Entry{}, false
	}
	return n.log.entries[index-n.log.base.Index-1], true
}

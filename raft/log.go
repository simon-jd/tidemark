package raft

import (
	"fmt"
	"sort"

	"github.com/simon-jd/tidemark/sim/bugs"
)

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

func (n *Node) receiveAppend(m Message) error {
	n.follow(m.Term, m.From)
	reply := Message{Type: MsgAppResp, To: m.From, Index: m.Index, Commit: n.hard.Commit}
	prev, ok := n.log.term(m.Index)
	if !ok || prev != m.LogTerm {
		if m.Index < n.log.base.Index {
			// This prefix is already part of a committed checkpoint. A legitimate
			// leader has it too, although this follower can no longer show its term.
			reply.Index = n.log.base.Index
		} else {
			reply.Reject = true
			reply.Hint = n.log.last() + 1
			if ok {
				at := sort.Search(len(n.log.entries), func(i int) bool { return n.log.entries[i].Term >= prev })
				reply.Hint, reply.HintTerm = n.log.base.Index+1+uint64(at), prev
				if prev == n.log.base.Term {
					reply.Hint = n.log.base.Index
				}
			}
		}
		n.send(reply)
		return nil
	}
	lastTerm := prev
	for i, e := range m.Entries {
		if e.Index != m.Index+1+uint64(i) || e.Term == 0 || e.Term < lastTerm || e.Term > m.Term || e.Kind > EntryConfig {
			return ErrInvalidMessage
		}
		if e.Kind == EntryConfig {
			if _, err := decodeMembership(e.Data); err != nil {
				return ErrInvalidMessage
			}
		}
		lastTerm = e.Term
	}
	for i, e := range m.Entries {
		term, ok := n.log.term(e.Index)
		if ok && term == e.Term {
			continue
		}
		if e.Index <= n.hard.Commit {
			return ErrCommittedConflict
		}
		if ok {
			if bugs.NoTruncate {
				break
			}
			keep := e.Index - n.log.base.Index - 1
			// Do not overwrite an old array still referenced by an in-flight RPC.
			n.log.entries = n.log.entries[:keep:keep]
			n.stable = min(n.stable, e.Index-1)
		}
		n.log.entries = append(n.log.entries, m.Entries[i:]...)
		break
	}
	reply.Index = m.Index + uint64(len(m.Entries))
	// A delayed partial append may match only a prefix of a divergent log.
	// Never promote the follower's unmatched tail to committed status.
	n.hard.Commit = max(n.hard.Commit, min(m.Commit, reply.Index, n.log.last()))
	reply.Commit = n.hard.Commit
	n.send(reply)
	return nil
}

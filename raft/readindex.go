package raft

import (
	"slices"

	"github.com/simon-jd/tidemark/sim/bugs"
)

type readRound struct {
	id, index uint64
	contexts  [][]byte
}
type readBarrier struct {
	queued    [][]byte
	pending   []readRound
	confirmed map[uint64]uint64
	next      uint64
	ready     []ReadState
}

// ReadIndex admits a linearizable read. Callers must wait for its ReadState,
// apply through ReadState.Index, and handle a failed leadership check.
func (n *Node) ReadIndex(ctx []byte) error {
	n.mutable()
	if n.role != Leader {
		return ErrNotLeader
	}
	if n.transfer.target != 0 {
		return ErrTransfer
	}
	if n.pendingConfig != 0 {
		return ErrConfigPending
	}
	n.reads.queued = append(n.reads.queued, slices.Clone(ctx))
	return nil
}
func (n *Node) beginReads() {
	r := &n.reads
	if n.role != Leader || len(r.queued) == 0 {
		return
	}
	term, ok := n.log.term(n.hard.Commit)
	if !ok || term != n.hard.Term {
		return
	}
	r.next++
	round := readRound{id: r.next, index: n.hard.Commit, contexts: r.queued}
	r.queued = nil
	if n.quorum() == 1 || bugs.ReadIndexNoQuorum {
		r.release(round, nil)
		return
	}
	r.pending = append(r.pending, round)
	if r.confirmed == nil {
		r.confirmed = make(map[uint64]uint64, len(n.peers))
	}
	r.confirmed[n.id] = round.id
	n.announce = true
}
func (r *readBarrier) latest() uint64 {
	if len(r.pending) == 0 {
		return 0
	}
	return r.next
}
func (n *Node) confirmRead(id, round uint64) {
	r := &n.reads
	if len(r.pending) == 0 || round > r.next || round <= r.confirmed[id] {
		return
	}
	// A response to a later heartbeat was sent after every earlier request.
	// It can confirm those earlier rounds too, never the other way around.
	r.confirmed[id] = round
	for i, member := range n.peers {
		n.matches[i] = r.confirmed[member]
	}
	slices.Sort(n.matches)
	confirmed := n.matches[len(n.matches)-n.quorum()]
	for len(r.pending) > 0 && r.pending[0].id <= confirmed {
		r.release(r.pending[0], nil)
		r.pending[0] = readRound{}
		r.pending = r.pending[1:]
	}
}
func (r *readBarrier) release(round readRound, err error) {
	index := round.index
	if err != nil {
		index = 0
	}
	for _, ctx := range round.contexts {
		r.ready = append(r.ready, ReadState{Index: index, Context: ctx, Err: err})
	}
}
func (r *readBarrier) cancel() {
	for i := range r.ready {
		r.ready[i].Err = ErrNotLeader
		r.ready[i].Index = 0
	}
	for _, round := range r.pending {
		r.release(round, ErrNotLeader)
	}
	r.release(readRound{contexts: r.queued}, ErrNotLeader)
	r.queued = nil
	r.pending = nil
	r.confirmed = nil
}

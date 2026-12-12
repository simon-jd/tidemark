package raft

import (
	"slices"
	"sort"

	"github.com/simon-jd/tidemark/sim/bugs"
)

type ProgressState uint8

const (
	Probe ProgressState = iota
	Replicate
	SnapshotState
)

// Progress is a read-only copy of a leader's knowledge of one peer.
// Match indexes confirmed durable entries. Next is optimistic in Replicate.
type Progress struct {
	State       ProgressState
	Match, Next uint64
	// Committed is the follower commit watermark last reported after sync.
	Committed     uint64
	Paused        bool
	Inflight      int
	SnapshotIndex uint64
}
type tracker struct {
	Progress
	// Acknowledgements are cumulative, so the highest index in each
	// outstanding message suffices. The window never exceeds MaxInflight.
	window []uint64
	sentAt uint64
}

func (n *Node) Progress(id uint64) (Progress, bool) {
	p, ok := n.progress[id]
	if !ok {
		return Progress{}, false
	}
	return p.Progress, true
}
func (p *tracker) probe(next uint64) {
	p.State = Probe
	p.Next = max(next, p.Match+1)
	p.Paused = false
	p.window = p.window[:0]
	p.Inflight = 0
	p.SnapshotIndex = 0
}
func (p *tracker) ack(index uint64) {
	p.State = Replicate
	p.Match = max(p.Match, index)
	p.Next = max(p.Next, p.Match+1)
	p.Paused = false
	p.SnapshotIndex = 0
	k := 0
	for k < len(p.window) && p.window[k] <= index {
		k++
	}
	if k > 0 {
		p.window = p.window[:copy(p.window, p.window[k:])]
	}
	p.Inflight = len(p.window)
}
func (n *Node) startReplication() {
	n.progress = make(map[uint64]*tracker, len(n.members))
	n.matches = make([]uint64, len(n.peers))
	for _, id := range n.members {
		p := &tracker{}
		p.probe(n.log.last() + 1)
		if id == n.id {
			p.ack(n.stable)
			p.Committed = n.saved.Commit
		}
		n.progress[id] = p
	}
	// A fresh entry in this term lets the new leader commit a preceding
	// prefix by implication, and supplies the barrier for ReadIndex.
	n.appendLocal(EntryNormal, nil)
}
func (n *Node) appendLocal(kind EntryKind, data []byte) {
	n.log.entries = append(n.log.entries, Entry{Index: n.log.last() + 1, Term: n.hard.Term, Kind: kind, Data: data})
	n.dirty = true
}

// Propose assigns Status().LastIndex+1 on success. A successful proposal
// still needs a committed entry before the client can observe success.
func (n *Node) Propose(data []byte) error {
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
	n.appendLocal(EntryNormal, slices.Clone(data))
	return nil
}
func (n *Node) maybeCommit() {
	// Own Match changes only in Advance. The quorum index is the lowest
	// replicated index among the largest quorum of Match values.
	for i, id := range n.peers {
		n.matches[i] = n.progress[id].Match
	}
	slices.Sort(n.matches)
	index := n.matches[len(n.matches)-n.quorum()]
	if index <= n.hard.Commit {
		return
	}
	term, ok := n.log.term(index)
	if !ok || (!bugs.CommitOldTerm && term != n.hard.Term) {
		return
	}
	n.hard.Commit = index
	n.announce = true
}

// emitReplication is called once per Ready batch. Proposals accepted in
// one turn share a single local durability barrier.
func (n *Node) emitReplication() {
	if n.role != Leader {
		return
	}
	if n.dirty {
		n.dirty = false
		for _, id := range n.members {
			if id != n.id {
				n.sendApp(id, n.progress[id])
			}
		}
	}
	n.driveTransfer()
	if n.announce {
		n.announce = false
		n.broadcastHeartbeat()
	}
}
func (n *Node) sendApp(id uint64, p *tracker) {
	if p.Paused || p.State == SnapshotState {
		return
	}
	if p.Next <= n.log.base.Index {
		n.sendSnapshot(id, p)
		return
	}
	for p.Inflight < n.maxInflight && p.Next <= n.log.last() {
		entries := n.log.rangeAt(p.Next, n.log.last())
		size := 0
		for i, e := range entries {
			size += len(e.Data) + 32
			if i > 0 && size > n.maxBytes {
				entries = entries[:i:i]
				break
			}
		}
		prev := p.Next - 1
		term, _ := n.log.term(prev)
		n.send(Message{Type: MsgApp, To: id, Index: prev, LogTerm: term, Commit: n.hard.Commit, Entries: entries})
		if p.Inflight == 0 {
			p.sentAt = n.now
		}
		if p.State == Probe {
			p.Paused = true
			return
		}
		last := entries[len(entries)-1].Index
		p.window = append(p.window, last)
		p.Inflight = len(p.window)
		p.Next = last + 1
	}
}
func (n *Node) broadcastHeartbeat() {
	for _, id := range n.members {
		if id == n.id {
			continue
		}
		p := n.progress[id]
		// A heartbeat confirms authority, never the follower's unverified tail.
		// Propagate a commit only through a previously acknowledged prefix.
		i := min(p.Match, n.hard.Commit)
		t, ok := n.log.term(i)
		if !ok {
			i = 0
		}
		n.send(Message{Type: MsgHeartbeat, To: id, Index: i, LogTerm: t, Commit: i, ReadID: n.reads.latest()})
	}
}
func (n *Node) heartbeatResponse(m Message) {
	p := n.progress[m.From]
	if p.Match >= n.log.last() {
		return
	}
	// A lost probe or a lost tail in a full pipeline must not permanently
	// stall replication. Heartbeat replies never advance Match by themselves.
	if p.State == SnapshotState && n.now-p.sentAt >= uint64(n.election) {
		p.probe(p.Match + 1)
	} else if p.State == Probe && p.Paused && n.now-p.sentAt >= uint64(n.heartbeat) {
		p.Paused = false
	} else if p.State == Replicate && p.Inflight > 0 && n.now-p.sentAt >= uint64(max(1, n.election/2)) {
		p.probe(p.Match + 1)
	}
	n.dirty = true
}
func (n *Node) appendResponse(m Message) {
	p := n.progress[m.From]
	if m.Index > n.log.last() || m.Index <= p.Match {
		return
	}
	if m.Reject {
		if p.State == SnapshotState || p.State == Probe && m.Index != p.Next-1 {
			return
		}
		next := m.Hint
		if m.HintTerm != 0 {
			// Find the rightmost occurrence of the peer's conflicting term.
			// A peer lacking that term instead retries at the follower's hint.
			at := sort.Search(len(n.log.entries), func(i int) bool { return n.log.entries[i].Term > m.HintTerm })
			i := n.log.base.Index + uint64(at)
			if t, ok := n.log.term(i); ok && t == m.HintTerm {
				next = i + 1
			}
		}
		p.probe(min(next, m.Index))
	} else {
		// Successful messages can arrive in reverse order. A higher response
		// also acknowledges all preceding appends in this pipeline.
		if p.State != Replicate {
			p.Next = m.Index + 1
		}
		p.ack(m.Index)
		p.sentAt = n.now
		n.maybeCommit()
	}
	n.dirty = true
}

// A match proves durable log replication. A commit watermark also proves
// that a recovering peer will reconstruct the corresponding voter set.
func (n *Node) recordCommit(m Message) {
	if m.Reject {
		return
	}
	p := n.progress[m.From]
	p.Committed = max(p.Committed, min(m.Commit, p.Match, n.hard.Commit))
}

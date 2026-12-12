package raft

import "slices"

// Compact discards the replicated prefix only after the owner has both
// synced the checkpoint and installed its metadata in the durable log.
func (n *Node) Compact(index uint64) error {
	n.mutable()
	s, e := n.SnapshotAt(index)
	if e != nil {
		return e
	}
	keep := index - n.log.base.Index
	n.log = log{base: s, entries: slices.Clone(n.log.entries[keep:])}
	if n.role == Leader {
		for _, id := range n.members {
			p := n.progress[id]
			if id != n.id && p.Next <= index && p.State != SnapshotState {
				p.probe(p.Match + 1)
				n.dirty = true
			}
		}
	}
	return nil
}
func (n *Node) sendSnapshot(id uint64, p *tracker) {
	s := n.log.base
	p.State = SnapshotState
	p.Paused = true
	p.SnapshotIndex = s.Index
	p.Inflight = 0
	p.window = p.window[:0]
	p.sentAt = n.now
	n.send(Message{Type: MsgSnap, To: id, Index: s.Index, LogTerm: s.Term, Snapshot: &s})
}
func (n *Node) receiveSnapshot(m Message) error {
	if m.Snapshot == nil {
		return ErrInvalidMessage
	}
	s := *m.Snapshot
	if s.Index == 0 || s.Term == 0 || s.Term > m.Term || m.Index != 0 && m.Index != s.Index || m.LogTerm != 0 && m.LogTerm != s.Term {
		return ErrInvalidMessage
	}
	if len(s.Voters) > 0 || len(s.Learners) > 0 {
		if _, e := makeMembership(s.Voters, s.Learners); e != nil {
			return ErrInvalidMessage
		}
	}
	n.follow(m.Term, m.From)
	t, found := n.log.term(s.Index)
	switch {
	case s.Index <= n.hard.Commit:
		// Duplicate or obsolete snapshot. Never roll back committed state.
		if found && t != s.Term {
			return ErrCommittedConflict
		}
	case found && t == s.Term:
		// A follower may still own a matching suffix that was acknowledged
		// to an earlier leader. Replay the prefix and retain that suffix.
		n.hard.Commit = s.Index
	default:
		n.log = log{base: s}
		n.hard.Commit = s.Index
		n.stable = min(n.stable, n.applied)
		n.pendingSnapshot = &s
	}
	n.send(Message{Type: MsgSnapResp, To: m.From, Index: s.Index, Commit: n.hard.Commit})
	return nil
}
func (n *Node) snapshotResponse(m Message) {
	p := n.progress[m.From]
	if p.State != SnapshotState || m.Index != p.SnapshotIndex {
		return
	}
	if m.Reject {
		p.probe(p.Match + 1)
	} else {
		p.Next = m.Index + 1
		p.ack(m.Index)
	}
	n.dirty = true
}

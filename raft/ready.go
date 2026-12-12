package raft

// Ready freezes the node until Advance. Repeated calls return the same
// batch, so a persistence scheduler can inspect the work without consuming it.
func (n *Node) Ready() (Ready, bool) {
	if n.frozen {
		return n.batch, true
	}
	n.beginReads()
	n.emitReplication()
	if n.hard == n.saved && len(n.messages) == 0 && len(n.immediate) == 0 && n.stable == n.log.last() && n.applied == n.hard.Commit && len(n.reads.ready) == 0 {
		return Ready{}, false
	}
	n.generation++
	n.frozen = true
	n.batch = Ready{
		generation: n.generation,
		ReadStates: n.reads.ready,
		Snapshot:   n.pendingSnapshot,
		HardState:  n.hard, Entries: n.log.rangeAt(max(n.stable, n.log.base.Index)+1, n.log.last()),
		Immediate: n.immediate, Messages: n.messages,
		CommittedEntries: n.log.rangeAt(max(n.applied, n.log.base.Index)+1, n.hard.Commit),
	}
	n.reads.ready = nil
	n.messages = nil
	n.immediate = nil
	return n.batch, true
}
func (n *Node) Advance(rd Ready) {
	if !n.frozen || rd.generation != n.generation {
		panic("raft: Advance without matching Ready")
	}
	n.pendingSnapshot = nil
	n.saved = n.hard
	n.stable = n.log.last()
	n.applied = n.hard.Commit
	n.batch = Ready{}
	n.frozen = false
	n.advanceMembership(rd)
	if n.role == Leader {
		local := n.progress[n.id]
		local.Committed = n.saved.Commit
		if n.stable > local.Match {
			local.ack(n.stable)
			n.maybeCommit()
		}
	}
}
func (n *Node) mutable() {
	if n.frozen {
		panic("raft: input before Advance")
	}
}

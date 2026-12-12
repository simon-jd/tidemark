package raft

import "slices"

type leadershipTransfer struct {
	target, started, lastSent uint64
	sent                      bool
}

// TransferLeader freezes new proposals while the selected target catches up.
// If it does not start a successful campaign, the current leader resumes
// admitting work after one election timeout.
func (n *Node) TransferLeader(to uint64) error {
	n.mutable()
	if n.role != Leader {
		return ErrNotLeader
	}
	if n.pendingConfig != 0 {
		return ErrConfigPending
	}
	if to == n.id || !slices.Contains(n.peers, to) {
		return ErrInvalidPeer
	}
	if n.transfer.target != 0 {
		if n.transfer.target == to {
			return nil
		}
		return ErrTransfer
	}
	n.transfer = leadershipTransfer{target: to, started: n.now}
	n.dirty = true
	return nil
}
func (n *Node) driveTransfer() {
	t := &n.transfer
	if t.target == 0 {
		return
	}
	if n.now-t.started >= uint64(n.election) {
		n.transfer = leadershipTransfer{}
		return
	}
	if n.progress[t.target].Match != n.log.last() {
		return
	}
	if t.sent && n.now-t.lastSent < uint64(n.heartbeat) {
		return
	}
	n.send(Message{Type: MsgTimeoutNow, To: t.target, Index: n.log.last(), LogTerm: n.log.lastTerm()})
	t.sent = true
	t.lastSent = n.now
}
func (n *Node) timeoutNow(m Message) {
	if n.role != Follower || m.From != n.lead || m.Index != n.log.last() || m.LogTerm != n.log.lastTerm() {
		return
	}
	n.campaign(false, true)
}

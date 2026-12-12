package raft

import (
	"fmt"
	"slices"

	"github.com/simon-jd/tidemark/sim/bugs"
)

type Node struct {
	reads                                 readBarrier
	transfer                              leadershipTransfer
	id                                    uint64
	peers                                 []uint64
	hard, saved                           HardState
	log                                   log
	stable, applied                       uint64
	role                                  Role
	lead                                  uint64
	now, leaderSince                      uint64
	election, heartbeat, timeout, elapsed int
	maxInflight, maxBytes                 int
	rng                                   uint64
	votes                                 map[uint64]bool
	active                                map[uint64]uint64

	progress        map[uint64]*tracker
	matches         []uint64
	dirty, announce bool

	pendingSnapshot     *Snapshot
	immediate, messages []Message
	frozen              bool
	batch               Ready
	generation          uint64
}

func New(c Config) (*Node, error) {
	if c.ElectionTick == 0 {
		c.ElectionTick = 10
	}
	if c.HeartbeatTick == 0 {
		c.HeartbeatTick = 1
	}
	if c.MaxInflight == 0 {
		c.MaxInflight = 8
	}
	if c.MaxBytes == 0 {
		c.MaxBytes = 256 << 10
	}
	if c.ElectionTick <= c.HeartbeatTick || c.HeartbeatTick < 1 || c.MaxInflight < 1 || c.MaxBytes < 1 {
		return nil, fmt.Errorf("raft: invalid timing or replication limits")
	}
	peers := slices.Clone(c.Peers)
	slices.Sort(peers)
	if !slices.Contains(peers, c.ID) || peers[0] == 0 || len(slices.Compact(peers)) != len(peers) {
		return nil, ErrInvalidPeer
	}
	l := log{base: c.Snapshot, entries: slices.Clone(c.Entries)}
	if e := l.validate(c.HardState, c.Applied); e != nil {
		return nil, e
	}
	n := &Node{
		id: c.ID, peers: peers, hard: c.HardState, saved: c.HardState, log: l,
		stable: l.last(), applied: c.Applied,
		election: c.ElectionTick, heartbeat: c.HeartbeatTick,
		maxInflight: c.MaxInflight, maxBytes: c.MaxBytes,
		rng: c.Seed ^ (c.ID * 0x9e3779b97f4a7c15),
	}
	n.resetElection()
	return n, nil
}
func (n *Node) Status() Status {
	return Status{ID: n.id, Term: n.hard.Term, Vote: n.hard.Vote, Leader: n.lead, Commit: n.hard.Commit, Applied: n.applied, LastIndex: n.log.last(), FirstIndex: n.log.base.Index + 1, Stable: n.stable, Role: n.role}
}
func (n *Node) quorum() int { return len(n.peers)/2 + 1 }
func (n *Node) resetElection() {
	// SplitMix64 with a per-member seed. Replay with the same seed, ID,
	// and sequence of logical events reproduces every timeout.
	n.rng += 0x9e3779b97f4a7c15
	r := n.rng
	r = (r ^ (r >> 30)) * 0xbf58476d1ce4e5b9
	r = (r ^ (r >> 27)) * 0x94d049bb133111eb
	r ^= r >> 31
	n.timeout = n.election + int(r%uint64(n.election+1))
	n.elapsed = 0
}
func (n *Node) Tick() {
	n.mutable()
	n.now++
	n.elapsed++
	if n.role != Leader {
		if n.elapsed >= n.timeout {
			n.campaign(true, false)
		}
		return
	}
	if n.now-n.leaderSince >= uint64(n.election) {
		recent := 1
		for _, id := range n.peers {
			if id != n.id && n.now-n.active[id] < uint64(n.election) {
				recent++
			}
		}
		if recent < n.quorum() {
			n.follow(n.hard.Term, 0)
			return
		}
	}
	if n.elapsed >= n.heartbeat {
		n.elapsed = 0
		n.announce = true
	}
}
func (n *Node) follow(term, leader uint64) {
	if n.role == Leader {
		n.reads.cancel()
		n.transfer = leadershipTransfer{}
	}
	if term > n.hard.Term || n.role == Leader {
		// Replies to a previous term may describe state overwritten later in
		// this very batch. Let the old sender time out and learn the new term.
		n.messages = nil
		n.immediate = nil
	}
	if term > n.hard.Term {
		n.hard.Term, n.hard.Vote = term, 0
	}
	n.role, n.lead = Follower, leader
	n.votes = nil
	n.active = nil
	n.progress = nil
	n.matches = nil
	n.dirty, n.announce = false, false
	n.resetElection()
}
func (n *Node) campaign(pre, force bool) {
	n.resetElection()
	n.lead = 0
	n.votes = map[uint64]bool{n.id: true}
	term, typ := n.hard.Term+1, MsgPreVote
	if pre {
		n.role = PreCandidate
	} else {
		n.role = Candidate
		n.hard.Term, n.hard.Vote = term, n.id
		typ = MsgVote
	}
	if n.quorum() == 1 {
		n.won()
		return
	}
	for _, id := range n.peers {
		if id != n.id {
			n.send(Message{Type: typ, To: id, Term: term, Index: n.log.last(), LogTerm: n.log.lastTerm(), Force: force})
		}
	}
}
func (n *Node) won() {
	if n.role == PreCandidate {
		n.campaign(false, false)
		return
	}
	n.role, n.lead = Leader, n.id
	n.leaderSince = n.now
	n.elapsed = 0
	n.votes = nil
	n.active = make(map[uint64]uint64, len(n.peers))
	n.startReplication()
}
func (n *Node) send(m Message) {
	m.From = n.id
	if m.Term == 0 {
		m.Term = n.hard.Term
	}
	if m.Type == MsgApp || bugs.VoteBeforeFsync && m.Type == MsgVoteResp && !m.Reject {
		n.immediate = append(n.immediate, m)
		return
	}
	n.messages = append(n.messages, m)
}
func (n *Node) vote(m Message) {
	pre := m.Type == MsgPreVote
	typ, term := MsgVoteResp, n.hard.Term
	if pre {
		typ = MsgPreVoteResp
	}
	valid := m.Term == n.hard.Term && (n.hard.Vote == 0 || n.hard.Vote == m.From)
	if pre {
		valid = m.Term > n.hard.Term && (n.lead == 0 || n.elapsed >= n.election)
	}
	lastTerm := n.log.lastTerm()
	current := m.LogTerm > lastTerm || m.LogTerm == lastTerm && m.Index >= n.log.last()
	grant := valid && (current || bugs.VoteIgnoresLog)
	if grant {
		if pre {
			term = m.Term
		} else {
			n.hard.Vote = m.From
			n.resetElection()
		}
	}
	n.send(Message{Type: typ, To: m.From, Term: term, Reject: !grant})
}
func (n *Node) countVote(m Message) {
	if m.Type == MsgPreVoteResp {
		if n.role != PreCandidate || !m.Reject && m.Term != n.hard.Term+1 {
			return
		}
	} else if n.role != Candidate || m.Term != n.hard.Term {
		return
	}
	if _, ok := n.votes[m.From]; ok {
		return
	}
	n.votes[m.From] = !m.Reject
	yes, no := 0, 0
	for _, v := range n.votes {
		if v {
			yes++
		} else {
			no++
		}
	}
	if yes >= n.quorum() {
		n.won()
	} else if no >= n.quorum() {
		n.follow(n.hard.Term, 0)
	}
}

// Step consumes an immutable message. The owner serializes inputs and is
// free to collect many messages or proposals before draining Ready.
func (n *Node) Step(m Message) error {
	n.mutable()
	if m.To != n.id || m.From == n.id || !slices.Contains(n.peers, m.From) {
		return ErrInvalidPeer
	}
	if m.Type < MsgPreVote || m.Type > MsgTimeoutNow {
		return ErrInvalidMessage
	}
	// Recent leader contact suppresses disruptive campaigns from isolated
	// peers. A requested handoff bypasses this check and pre-vote.
	if m.Type == MsgVote && m.Term > n.hard.Term && !m.Force && n.lead != 0 && n.elapsed < n.election {
		n.send(Message{Type: MsgVoteResp, To: m.From, Reject: true})
		return nil
	}
	if m.Term > n.hard.Term && m.Type != MsgPreVote && !(m.Type == MsgPreVoteResp && !m.Reject) {
		n.follow(m.Term, 0)
	}
	if m.Type == MsgVote || m.Type == MsgPreVote {
		n.vote(m)
		return nil
	}
	if m.Term < n.hard.Term {
		switch m.Type {
		case MsgHeartbeat:
			n.send(Message{Type: MsgHeartbeatResp, To: m.From, Reject: true})
		case MsgApp:
			n.send(Message{Type: MsgAppResp, To: m.From, Reject: true, Index: m.Index})
		case MsgSnap:
			n.send(Message{Type: MsgSnapResp, To: m.From, Reject: true, Index: m.Index})
		}
		return nil
	}
	switch m.Type {
	case MsgTimeoutNow:
		n.timeoutNow(m)
	case MsgPreVoteResp, MsgVoteResp:
		n.countVote(m)
	case MsgApp:
		return n.receiveAppend(m)
	case MsgSnap:
		return n.receiveSnapshot(m)
	case MsgSnapResp:
		if n.role == Leader {
			n.active[m.From] = n.now
			n.snapshotResponse(m)
		}
	case MsgHeartbeat:
		n.follow(m.Term, m.From)
		if t, ok := n.log.term(m.Index); ok && t == m.LogTerm {
			n.hard.Commit = max(n.hard.Commit, min(m.Index, m.Commit))
		}
		n.send(Message{Type: MsgHeartbeatResp, To: m.From, ReadID: m.ReadID})
	case MsgAppResp, MsgHeartbeatResp:
		if n.role == Leader {
			n.active[m.From] = n.now
			if m.Type == MsgAppResp {
				n.appendResponse(m)
			} else if !m.Reject {
				n.heartbeatResponse(m)
				n.confirmRead(m.From, m.ReadID)
			}
		}
	}
	return nil
}

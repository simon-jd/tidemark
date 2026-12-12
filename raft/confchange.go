package raft

import (
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
)

// ConfigChange is a single replicated membership operation. Endpoint routing
// is owned by the host. A member ID identifies one process lineage and must
// not be recycled for an unrelated replica.
type ConfigChange struct {
	Type ConfigChangeType
	ID   uint64
}
type ConfigChangeType uint8

const (
	AddLearner ConfigChangeType = iota + 1
	PromoteLearner
	RemoveMember
)

var (
	ErrConfigPending   = errors.New("raft: wait for the current-term barrier or pending configuration")
	ErrConfigUnchanged = errors.New("raft: requested membership already in effect")
	ErrLearnerBehind   = errors.New("raft: learner has not acknowledged the full log")
	ErrInvalidChange   = errors.New("raft: invalid membership change")
)

type membership struct {
	peers    []uint64 // voting members
	learners []uint64
	members  []uint64 // replication targets, including non-voters
}

func makeMembership(voters, learners []uint64) (membership, error) {
	c := membership{peers: slices.Clone(voters), learners: slices.Clone(learners)}
	if len(c.peers) == 0 {
		return membership{}, ErrInvalidPeer
	}
	slices.Sort(c.peers)
	slices.Sort(c.learners)
	c.members = append(slices.Clone(c.peers), c.learners...)
	slices.Sort(c.members)
	if c.members[0] == 0 || len(slices.Compact(c.members)) != len(c.members) {
		return membership{}, ErrInvalidPeer
	}
	return c, nil
}

// Each entry contains the complete resulting sets. Lagging replicas and
// restarts can reconstruct membership independently of the application WAL.
func (c membership) encode() []byte {
	b := make([]byte, 0, 8+8*len(c.members))
	b = append(b, "CFG1"...)
	b = binary.LittleEndian.AppendUint32(b, uint32(len(c.peers)))
	for _, id := range c.peers {
		b = binary.LittleEndian.AppendUint64(b, id)
	}
	for _, id := range c.learners {
		b = binary.LittleEndian.AppendUint64(b, id)
	}
	return b
}
func decodeMembership(b []byte) (membership, error) {
	if len(b) < 16 || len(b)%8 != 0 || string(b[:4]) != "CFG1" {
		return membership{}, ErrInvalidChange
	}
	nv := int(binary.LittleEndian.Uint32(b[4:]))
	ids := make([]uint64, (len(b)-8)/8)
	if nv < 1 || nv > len(ids) {
		return membership{}, ErrInvalidChange
	}
	for i := range ids {
		ids[i] = binary.LittleEndian.Uint64(b[8+i*8:])
	}
	return makeMembership(ids[:nv], ids[nv:])
}
func (n *Node) initMembership(c Config) error {
	if len(c.Peers) == 0 && len(c.Learners) == 0 && c.Snapshot.Index > 0 {
		c.Peers, c.Learners = c.Snapshot.Voters, c.Snapshot.Learners
	}
	bootstrap, e := makeMembership(c.Peers, c.Learners)
	if e != nil {
		return e
	}
	n.known = slices.Clone(c.KnownPeers)
	n.bootstrap = bootstrap
	n.membership = bootstrap
	if len(c.Snapshot.Voters) > 0 || len(c.Snapshot.Learners) > 0 {
		n.membership, e = makeMembership(c.Snapshot.Voters, c.Snapshot.Learners)
		if e != nil {
			return e
		}
	}
	n.configIndex = c.Snapshot.Index
	for _, entry := range c.Entries {
		if entry.Kind != EntryConfig {
			continue
		}
		m, e := decodeMembership(entry.Data)
		if e != nil {
			return fmt.Errorf("raft: membership at index %d: %w", entry.Index, e)
		}
		if entry.Index <= c.HardState.Commit {
			n.membership = m
			n.configIndex = entry.Index
		}
	}
	if n.id == 0 || !slices.Contains(bootstrap.members, n.id) && !slices.Contains(n.members, n.id) && !slices.Contains(n.known, n.id) {
		return ErrInvalidPeer
	}
	return nil
}

// Members returns the latest durable voting and non-voting sets, sorted
// by ID. Uncommitted configuration entries do not affect these sets.
func (n *Node) Members() (voters, learners []uint64) {
	return slices.Clone(n.peers), slices.Clone(n.learners)
}
func (n *Node) isVoter(id uint64) bool { return slices.Contains(n.peers, id) }

// ProposeConfigChange appends one change under the existing quorum. A new
// leader must first commit and apply a current-term entry. That barrier
// resolves any configuration inherited from an earlier leader. Normal
// admission pauses until Advance has installed the committed member set.
func (n *Node) ProposeConfigChange(change ConfigChange) error {
	n.mutable()
	if n.role != Leader {
		return ErrNotLeader
	}
	if n.transfer.target != 0 {
		return ErrTransfer
	}
	if term, ok := n.Term(n.applied); n.pendingConfig != 0 || !ok || term != n.hard.Term {
		return ErrConfigPending
	}
	id := change.ID
	if id == 0 {
		return ErrInvalidPeer
	}
	voters, learners := n.Members()
	remove := func(ids []uint64) []uint64 { return slices.DeleteFunc(ids, func(v uint64) bool { return v == id }) }
	switch change.Type {
	case AddLearner:
		if slices.Contains(n.members, id) {
			return ErrConfigUnchanged
		}
		learners = append(learners, id)
	case PromoteLearner:
		if n.isVoter(id) {
			return ErrConfigUnchanged
		}
		if !slices.Contains(learners, id) {
			return ErrInvalidChange
		}
		if n.progress[id].Match < n.log.last() {
			return ErrLearnerBehind
		}
		voters = append(voters, id)
		learners = remove(learners)
	case RemoveMember:
		if !slices.Contains(n.members, id) {
			return ErrConfigUnchanged
		}
		if n.isVoter(id) {
			if len(voters) == 1 {
				return ErrInvalidChange
			}
			// The previous change might have promoted a learner. Acknowledging
			// the entry alone does not tell us it knows it may now cast a vote.
			// Keep the existing quorum until each surviving voter has learned
			// that configuration, including after a crash and a leader change.
			for _, voter := range n.peers {
				if voter != id && voter != n.id && n.progress[voter].Committed < n.configIndex {
					return ErrConfigPending
				}
			}
		}
		voters = remove(voters)
		learners = remove(learners)
	default:
		return ErrInvalidChange
	}
	next, e := makeMembership(voters, learners)
	if e != nil {
		return e
	}
	n.reads.cancel()
	n.appendLocal(EntryConfig, next.encode())
	n.pendingConfig = n.log.last()
	return nil
}

func (n *Node) restorePending() {
	n.pendingConfig = 0
	for _, e := range n.log.rangeAt(max(n.applied, n.log.base.Index)+1, n.log.last()) {
		if e.Kind == EntryConfig {
			n.pendingConfig = e.Index
			break
		}
	}
}

// Applying a committed entry twice after a restart must not reinstall an
// older set when New already reconstructed through HardState.Commit.
func (n *Node) advanceMembership(rd Ready) {
	index := n.configIndex
	next := n.membership
	if s := rd.Snapshot; s != nil && s.Index > index {
		if len(s.Voters) > 0 {
			next, _ = makeMembership(s.Voters, s.Learners)
		}
		index = s.Index
	}
	for _, e := range rd.CommittedEntries {
		if e.Kind == EntryConfig && e.Index > index {
			// Entries are validated on receipt, proposal, or recovery.
			next, _ = decodeMembership(e.Data)
			index = e.Index
		}
	}
	if n.pendingConfig <= n.applied {
		n.pendingConfig = 0
	}
	if index == n.configIndex {
		return
	}
	n.configIndex = index
	n.membership = next
	if n.role != Leader {
		return
	}
	if !n.isVoter(n.id) {
		n.follow(n.hard.Term, 0)
		return
	}
	progress := make(map[uint64]*tracker, len(n.members))
	for _, id := range n.members {
		p := n.progress[id]
		if p == nil {
			p = &tracker{}
			p.probe(1)
		}
		progress[id] = p
	}
	n.progress = progress
	n.matches = make([]uint64, len(n.peers))
	n.reads.cancel()
	n.announce, n.dirty = true, true
	n.maybeCommit()
}

// SnapshotAt captures membership as of the checkpoint's exact index. A
// checkpoint may intentionally trail the latest applied configuration.
func (n *Node) SnapshotAt(index uint64) (Snapshot, error) {
	if index <= n.log.base.Index || index > n.applied {
		return Snapshot{}, ErrCompact
	}
	term, ok := n.log.term(index)
	if !ok {
		return Snapshot{}, ErrCompact
	}
	c := n.membership
	if index < n.configIndex {
		c = n.bootstrap
		base := n.log.base
		if len(base.Voters) > 0 {
			c, _ = makeMembership(base.Voters, base.Learners)
		}
		for _, entry := range n.log.rangeAt(base.Index+1, index) {
			if entry.Kind == EntryConfig {
				c, _ = decodeMembership(entry.Data)
			}
		}
	}
	return Snapshot{Index: index, Term: term, Voters: slices.Clone(c.peers), Learners: slices.Clone(c.learners)}, nil
}

// A learner or a retired member cannot initiate or participate in an
// election. A newly promoted leader can still bring a lagging follower up
// to date if it is among the host's preconfigured peers.
func (n *Node) admit(m Message) (bool, error) {
	if m.To != n.id || m.From == n.id || m.From == 0 {
		return false, ErrInvalidPeer
	}
	voter := n.isVoter(m.From)
	switch m.Type {
	case MsgVote, MsgVoteResp, MsgPreVote, MsgPreVoteResp, MsgTimeoutNow:
		return voter && n.isVoter(n.id), nil
	case MsgApp, MsgHeartbeat, MsgSnap:
		if slices.Contains(n.known, m.From) {
			return true, nil
		}
	}
	if voter || slices.Contains(n.learners, m.From) {
		return true, nil
	}
	// A final heartbeat response from a removed replica can arrive after
	// every other member has switched to the new configuration.
	if n.configIndex != 0 || slices.Contains(n.known, m.From) {
		return false, nil
	}
	return false, ErrInvalidPeer
}

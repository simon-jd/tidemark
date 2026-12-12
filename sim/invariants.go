package sim

import (
	"crypto/sha256"
	"encoding/binary"

	"github.com/simon-jd/tidemark/raft"
)

type digest = [32]byte
type position struct{ index, term uint64 }
type invariants struct {
	leaders map[uint64]uint64
	// The hash at (index,term) covers every preceding entry as well. Keeping
	// old pairs checks against crashed nodes, truncated logs and prior leaders.
	seen      map[position]digest
	committed []digest
	applied   []digest
}

func (i *invariants) init() {
	i.leaders = map[uint64]uint64{}
	i.seen = map[position]digest{}
	i.committed = []digest{{}}
	i.applied = []digest{{}}
}
func hashEntry(prev digest, e raft.Entry) digest {
	var head [49]byte
	copy(head[:], prev[:])
	binary.BigEndian.PutUint64(head[32:], e.Index)
	binary.BigEndian.PutUint64(head[40:], e.Term)
	head[48] = byte(e.Kind)
	h := sha256.New()
	h.Write(head[:])
	h.Write(e.Data)
	var out digest
	h.Sum(out[:0])
	return out
}
func (s *system) recordEntries(p *peer, batch []raft.Entry) {
	for _, e := range batch {
		if e.Index == 0 || e.Index > uint64(len(p.prefix)) {
			violation("LogMatching", "gap n=%d entry=%d len=%d", p.id, e.Index, len(p.prefix))
		}
		d := hashEntry(p.prefix[e.Index-1], e)
		where := position{e.Index, e.Term}
		if known, ok := s.checks.seen[where]; ok && known != d {
			violation("LogMatching", "node %d term %d index %d diverged", p.id, e.Term, e.Index)
		}
		if e.Index <= p.highCommit && e.Index < uint64(len(s.checks.committed)) && s.checks.committed[e.Index] != d {
			violation("LeaderCompleteness", "n=%d overwrote committed index %d", p.id, e.Index)
		}
		s.checks.seen[where] = d
		p.prefix = append(p.prefix[:e.Index], d)
	}
}
func (s *system) resetPrefix(p *peer, meta raft.Snapshot) {
	if meta.Index >= uint64(len(s.checks.committed)) {
		violation("SnapshotSafety", "checkpoint %d is uncommitted", meta.Index)
	}
	if meta.Index > 0 && s.checks.seen[position{meta.Index, meta.Term}] != s.checks.committed[meta.Index] {
		violation("SnapshotSafety", "bad checkpoint term at %d", meta.Index)
	}
	p.prefix = append(p.prefix[:0], s.checks.committed[:meta.Index+1]...)
}
func (s *system) record(p *peer, r raft.Ready) {
	if r.Snapshot != nil {
		s.resetPrefix(p, *r.Snapshot)
	}
	s.recordEntries(p, r.Entries)
}
func (s *system) observe(p *peer) {
	st := p.node.Status()
	if st == p.last {
		return
	}
	if s.Trace != nil {
		s.trace("  n%d %s term=%d lead=%d vote=%d last=%d stable=%d commit=%d apply=%d", p.id, st.Role, st.Term, st.Leader, st.Vote, st.LastIndex, st.Stable, st.Commit, st.Applied)
	}
	if st.LastIndex+1 != uint64(len(p.prefix)) {
		violation("LogMatching", "n=%d reported last %d after prefix %d", p.id, st.LastIndex, len(p.prefix)-1)
	}
	if st.Commit < st.Applied || st.Commit > st.LastIndex || st.Commit < p.highCommit || st.Applied < p.highApplied || st.Commit < p.last.Commit || st.Applied < p.last.Applied {
		violation("Monotonicity", "node %d from %+v to %+v (durable commit %d, prior applied %d)", p.id, p.last, st, p.highCommit, p.highApplied)
	}
	if st.Role == raft.Leader {
		known := s.checks.leaders[st.Term]
		if known != 0 && known != p.id {
			violation("ElectionSafety", "term %d leaders %d,%d", st.Term, known, p.id)
		}
		if known == 0 {
			s.checks.leaders[st.Term] = p.id
			s.report.Elections++
			idx := len(s.checks.committed) - 1
			if len(p.prefix) <= idx || p.prefix[idx] != s.checks.committed[idx] {
				violation("LeaderCompleteness", "n=%d term=%d lacks committed index %d", p.id, st.Term, idx)
			}
		}
		if st.Commit > p.last.Commit {
			t, ok := p.node.Term(st.Commit)
			if !ok || t != st.Term {
				violation("CurrentTermCommit", "term %d leader %d counted replicas for term %d index %d", st.Term, p.id, t, st.Commit)
			}
		}
	} else if p.last.Role == raft.Leader {
		clear(p.pending)
		clear(p.reads)
		p.readAcks = [6]uint64{}
		p.latestRound = 0
	}
	if st.Commit > p.last.Commit {
		prior := min(st.Commit, uint64(len(s.checks.committed)-1))
		if p.prefix[prior] != s.checks.committed[prior] {
			violation("StateMachineSafety", "node %d conflicting commit at %d", p.id, prior)
		}
		if st.Commit > prior {
			s.checks.committed = append(s.checks.committed, p.prefix[prior+1:st.Commit+1]...)
		}
	}
	p.highApplied = max(p.highApplied, st.Applied)
	p.last = st
}
func (s *system) checkApplication(p *peer, e raft.Entry) {
	if e.Index != p.machine.applied()+1 || e.Index >= uint64(len(s.checks.committed)) {
		violation("StateMachineSafety", "n=%d apply gap or uncommitted at %d", p.id, e.Index)
	}
	d := hashEntry(p.prefix[e.Index-1], e)
	if d != s.checks.committed[e.Index] {
		violation("StateMachineSafety", "node %d applied conflicting index %d", p.id, e.Index)
	}
	a := s.checks.applied
	if e.Index == uint64(len(a)) {
		s.checks.applied = append(a, d)
	} else if e.Index > uint64(len(a)) || a[e.Index] != d {
		violation("StateMachineSafety", "apply mismatch at %d", e.Index)
	}
}
func (s *system) checkReply(p *peer, m raft.Message) {
	if m.Reject {
		return
	}
	switch m.Type {
	case raft.MsgVoteResp:
		if p.stable.Term != m.Term || p.stable.Vote != m.To {
			violation("DurableVote", "n=%d granted vote term=%d to=%d before fsync, durable=%+v", p.id, m.Term, m.To, p.stable)
		}
	case raft.MsgAppResp, raft.MsgSnapResp:
		if p.stable.Term < m.Term || m.Index > p.stableLast {
			violation("DurableAppend", "n=%d replied to %d at %d before fsync (stable=%d)", p.id, m.To, m.Index, p.stableLast)
		}
	}
}

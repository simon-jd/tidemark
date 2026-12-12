package raft

import pb "github.com/simon-jd/tidemark/proto/tidemark/v1"

// Proto and FromProto borrow immutable payloads from their input.
func (m Message) Proto() *pb.RaftMessage {
	p := &pb.RaftMessage{
		Type: pb.RaftMessageType(m.Type), From: m.From, To: m.To, Term: m.Term,
		Index: m.Index, LogTerm: m.LogTerm, Commit: m.Commit, Hint: m.Hint, HintTerm: m.HintTerm,
		ReadId: m.ReadID, Reject: m.Reject, Force: m.Force,
	}
	if m.Snapshot != nil {
		s := m.Snapshot
		p.Snapshot = &pb.RaftSnapshot{Index: s.Index, Term: s.Term, Voters: s.Voters, Learners: s.Learners}
	}
	if len(m.Entries) > 0 {
		p.Entries = make([]*pb.RaftEntry, len(m.Entries))
		for i, e := range m.Entries {
			p.Entries[i] = &pb.RaftEntry{Index: e.Index, Term: e.Term, Data: e.Data, Kind: uint32(e.Kind)}
		}
	}
	return p
}
func FromProto(p *pb.RaftMessage) Message {
	if p == nil || p.Type < 1 || p.Type > pb.RaftMessageType_RAFT_TIMEOUT_NOW {
		return Message{}
	}
	m := Message{Type: MessageType(p.Type), From: p.From, To: p.To, Term: p.Term,
		Index: p.Index, LogTerm: p.LogTerm, Commit: p.Commit, Hint: p.Hint, HintTerm: p.HintTerm,
		ReadID: p.ReadId, Reject: p.Reject, Force: p.Force}
	if p.Snapshot != nil {
		s := p.Snapshot
		m.Snapshot = &Snapshot{Index: s.Index, Term: s.Term, Voters: s.Voters, Learners: s.Learners}
	}
	if len(p.Entries) > 0 {
		m.Entries = make([]Entry, len(p.Entries))
		for i, e := range p.Entries {
			if e == nil || e.Kind > uint32(EntryConfig) {
				return Message{}
			}
			m.Entries[i] = Entry{Index: e.Index, Term: e.Term, Data: e.Data, Kind: EntryKind(e.Kind)}
		}
	}
	return m
}

package raft

import (
	"errors"
	"reflect"
	"testing"
)

func termEntries(terms ...uint64) []Entry {
	out := make([]Entry, len(terms))
	for i, t := range terms {
		out[i] = Entry{Index: uint64(i + 1), Term: t, Data: []byte{byte(t)}}
	}
	return out
}
func msgs(rd Ready, to uint64, typ MessageType) []Message {
	var out []Message
	for _, list := range [][]Message{rd.Immediate, rd.Messages} {
		for _, m := range list {
			if m.To == to && m.Type == typ {
				out = append(out, m)
			}
		}
	}
	return out
}
func only(t *testing.T, rd Ready, to uint64, typ MessageType) Message {
	t.Helper()
	ms := msgs(rd, to, typ)
	if len(ms) != 1 {
		t.Fatalf("expected one %s to %d: %+v", typ, to, rd)
	}
	return ms[0]
}
func TestConflictingSuffixReplaced(t *testing.T) {
	n := node(t, Config{ID: 2, Peers: []uint64{1, 2, 3}, HardState: HardState{Term: 4, Commit: 1}, Applied: 1, Entries: termEntries(1, 2, 2, 4, 4)})
	old, _ := n.Entry(4)
	step(t, n, Message{Type: MsgApp, From: 1, To: 2, Term: 5, Index: 1, LogTerm: 1, Commit: 6, Entries: termEntries(1, 2, 5)[1:]})
	rd, ok := n.Ready()
	if !ok || len(rd.Immediate) > 0 || len(rd.Entries) != 1 || rd.Entries[0].Index != 3 || rd.Entries[0].Term != 5 {
		t.Fatalf("wrong durable suffix %+v", rd)
	}
	if len(rd.CommittedEntries) != 2 || rd.HardState.Commit != 3 || only(t, rd, 1, MsgAppResp).Index != 3 {
		t.Fatalf("wrong commit or reply %+v", rd)
	}
	if _, ok := n.Entry(4); ok || old.Term != 4 {
		t.Fatal("old suffix remains visible")
	}
	n.Advance(rd)
	if s := n.Status(); s.LastIndex != 3 || s.Stable != 3 || s.Commit != 3 || s.Applied != 3 {
		t.Fatal(s)
	}
}
func TestDelayedShortAppendNeverCommitsDivergentTail(t *testing.T) {
	n := node(t, Config{ID: 2, Peers: []uint64{1, 2, 3}, HardState: HardState{Term: 4}, Entries: termEntries(1, 1, 2, 2, 3)})
	step(t, n, Message{Type: MsgApp, From: 1, To: 2, Term: 5, Index: 1, LogTerm: 1, Entries: termEntries(1, 1)[1:], Commit: 5})
	rd := advance(t, n)
	if rd.HardState.Commit != 2 || only(t, rd, 1, MsgAppResp).Index != 2 || n.Status().LastIndex != 5 {
		t.Fatal("commit passed matched prefix")
	}
}
func TestCommittedSuffixCannotBeReplaced(t *testing.T) {
	n := node(t, Config{ID: 2, Peers: []uint64{1, 2, 3}, HardState: HardState{Term: 2, Commit: 2}, Applied: 2, Entries: termEntries(1, 2)})
	e := n.Step(Message{Type: MsgApp, From: 1, To: 2, Term: 3, Index: 1, LogTerm: 1, Entries: termEntries(1, 3)[1:]})
	if !errors.Is(e, ErrCommittedConflict) {
		t.Fatalf("expected safety error, got %v", e)
	}
	if term, _ := n.Term(2); term != 2 {
		t.Fatal("changed committed term")
	}
}
func leaderWithPrefix(t *testing.T, entries []Entry, options func(*Config)) *Node {
	t.Helper()
	c := Config{ID: 1, Peers: []uint64{1, 2, 3}, HardState: HardState{Term: 6}, Entries: entries}
	if options != nil {
		options(&c)
	}
	n := node(t, c)
	n.campaign(false, false)
	advance(t, n)
	for id := uint64(2); id <= uint64(n.quorum()); id++ {
		step(t, n, Message{Type: MsgVoteResp, From: id, To: 1, Term: 7})
	}
	if n.Status().Role != Leader {
		t.Fatalf("no leader %+v", n.Status())
	}
	return n
}
func TestConflictBackoffSkipsWholeTerms(t *testing.T) {
	l := leaderWithPrefix(t, termEntries(1, 1, 2, 2, 4, 5, 5), nil)
	f := node(t, Config{ID: 2, Peers: []uint64{1, 2, 3}, HardState: HardState{Term: 6}, Entries: termEntries(1, 1, 2, 2, 3, 3, 3, 3)})
	probe := only(t, advance(t, l), 2, MsgApp)
	step(t, f, probe)
	reject := only(t, advance(t, f), 1, MsgAppResp)
	if !reject.Reject || reject.HintTerm != 3 || reject.Hint != 5 {
		t.Fatalf("no term hint: %+v", reject)
	}
	step(t, l, reject)
	retry := only(t, advance(t, l), 2, MsgApp)
	if retry.Index != 4 || retry.LogTerm != 2 {
		t.Fatalf("backed off one entry at a time: %+v", retry)
	}
	step(t, f, retry)
	ack := only(t, advance(t, f), 1, MsgAppResp)
	if ack.Reject || ack.Index != 8 {
		t.Fatalf("unexpected ack %+v", ack)
	}
	// If the conflicting term also exists locally, skip to its *end*.
	l = leaderWithPrefix(t, termEntries(1, 2, 2, 2, 3, 3, 5), nil)
	advance(t, l)
	step(t, l, Message{Type: MsgAppResp, From: 2, To: 1, Term: 7, Reject: true, Index: 7, Hint: 2, HintTerm: 2})
	if m := only(t, advance(t, l), 2, MsgApp); m.Index != 4 {
		t.Fatalf("failed local term lookup: %+v", m)
	}
}
func TestFigure8PreviousTermRequiresCurrentBarrier(t *testing.T) {
	// New leader has a term-2 entry. Two peers catch up to this prefix,
	// giving three replicas out of five before anyone replicates term 7.
	l := leaderWithPrefix(t, termEntries(2), func(c *Config) { c.Peers = []uint64{1, 2, 3, 4, 5}; c.MaxBytes = 1 })
	advance(t, l)
	for _, id := range []uint64{2, 3} {
		step(t, l, Message{Type: MsgAppResp, From: id, To: 1, Term: 7, Reject: true, Index: 1, Hint: 1})
		m := only(t, advance(t, l), id, MsgApp)
		if m.Index != 0 || len(m.Entries) != 1 || m.Entries[0].Term != 2 {
			t.Fatal("expected old-term prefix only")
		}
		step(t, l, Message{Type: MsgAppResp, From: id, To: 1, Term: 7, Index: 1})
		if m := only(t, advance(t, l), id, MsgApp); len(m.Entries) != 1 || m.Entries[0].Term != 7 {
			t.Fatal("missing current-term barrier")
		}
	}
	if s := l.Status(); s.Commit != 0 {
		t.Fatalf("committed old term by replica count alone: %+v", s)
	}
	for _, id := range []uint64{2, 3} {
		step(t, l, Message{Type: MsgAppResp, From: id, To: 1, Term: 7, Index: 2})
	}
	rd := advance(t, l)
	if len(rd.CommittedEntries) != 2 || l.Status().Commit != 2 {
		t.Fatalf("indirect commit failed: %+v", rd)
	}
}
func TestProbePipelineAndStaleRejections(t *testing.T) {
	l := leaderWithPrefix(t, nil, func(c *Config) { c.MaxBytes = 1; c.MaxInflight = 3 })
	for range 8 {
		if e := l.Propose([]byte("p")); e != nil {
			t.Fatal(e)
		}
	}
	rd := advance(t, l)
	if len(rd.Entries) != 9 || len(msgs(rd, 2, MsgApp)) != 1 {
		t.Fatal("probe must admit one message while batching WAL writes")
	}
	for _, m := range rd.Messages {
		if m.Type == MsgApp {
			t.Fatal("leader serialized local and remote appends")
		}
	}
	if p, _ := l.Progress(2); p.State != Probe || !p.Paused {
		t.Fatal(p)
	}
	step(t, l, Message{Type: MsgAppResp, From: 2, To: 1, Term: 7, Index: 1})
	rd = advance(t, l)
	ms := msgs(rd, 2, MsgApp)
	if len(ms) != 3 || ms[0].Index != 1 || ms[2].Index != 3 {
		t.Fatalf("expected three pipelined Appends, got %+v", ms)
	}
	if p, _ := l.Progress(2); p.State != Replicate || p.Inflight != 3 || p.Next != 5 {
		t.Fatal(p)
	}
	step(t, l, Message{Type: MsgAppResp, From: 2, To: 1, Term: 7, Index: 3})
	if ms := msgs(advance(t, l), 2, MsgApp); len(ms) != 2 {
		t.Fatal("window not replenished")
	}
	before, _ := l.Progress(2)
	step(t, l, Message{Type: MsgAppResp, From: 2, To: 1, Term: 7, Index: 1, Reject: true, Hint: 1})
	step(t, l, Message{Type: MsgAppResp, From: 2, To: 1, Term: 7, Index: 1})
	if after, _ := l.Progress(2); !reflect.DeepEqual(before, after) {
		t.Fatalf("stale response rolled back %+v to %+v", before, after)
	}
}
func TestOnlyDurableLocalReplicaCounts(t *testing.T) {
	g := newGroup(t, 3)
	l := elect(t, g)
	old := l.Status()
	data := []byte("command")
	if e := l.Propose(data); e != nil {
		t.Fatal(e)
	}
	data[0] = 'X'
	idx := l.Status().LastIndex
	if idx != old.LastIndex+1 {
		t.Fatal("proposal missing")
	}
	if e, _ := l.Entry(idx); string(e.Data) != "command" {
		t.Fatal("caller buffer retained")
	}
	if p, _ := l.Progress(l.id); p.Match != old.Stable {
		t.Fatal("local matched before durability")
	}
	// Model an immediately delivered follower acknowledgement while the
	// owner's batch has yet to enter the persistence stage.
	step(t, l, Message{Type: MsgAppResp, From: l.id%3 + 1, To: l.id, Term: old.Term, Index: idx})
	if l.Status().Commit != old.Commit {
		t.Fatal("unflushed local replica contributed to majority")
	}
	rd, ok := l.Ready()
	if !ok || len(rd.Entries) != 1 || rd.HardState.Commit != old.Commit {
		t.Fatal(rd)
	}
	l.Advance(rd)
	if l.Status().Commit != idx {
		t.Fatal("durable replica did not contribute")
	}
}
func TestReplicateAfterLostAppOrAck(t *testing.T) {
	g := newGroup(t, 3)
	l := elect(t, g)
	for i := 0; i < 15; i++ {
		if e := l.Propose([]byte{byte(i)}); e != nil {
			t.Fatal(e)
		}
		drain(t, g, func(m Message) bool { return m.Type == MsgApp || m.Type == MsgAppResp })
	}
	for range 40 {
		tickGroup(t, g, nil)
	}
	for _, n := range g {
		if n.Status().Applied != 16 {
			t.Fatalf("lagged after healing: %+v", n.Status())
		}
	}
	for _, n := range g {
		if n != l && !errors.Is(n.Propose([]byte{1}), ErrNotLeader) {
			t.Fatal("accepted follower proposal")
		}
	}
}
func TestSingleMemberGroupCommit(t *testing.T) {
	n := elect(t, newGroup(t, 1))
	for range 100 {
		if e := n.Propose([]byte("x")); e != nil {
			t.Fatal(e)
		}
	}
	rd := advance(t, n)
	if len(rd.Entries) != 100 || len(rd.CommittedEntries) != 0 {
		t.Fatalf("bad group size %d", len(rd.Entries))
	}
	if rd = advance(t, n); len(rd.CommittedEntries) != 100 || rd.HardState.Commit != 101 {
		t.Fatal("did not commit complete fsync group")
	}
}

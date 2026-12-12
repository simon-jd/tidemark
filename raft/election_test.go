package raft

import (
	"reflect"
	"testing"
)

func node(t *testing.T, c Config) *Node {
	t.Helper()
	n, e := New(c)
	if e != nil {
		t.Fatal(e)
	}
	return n
}
func newGroup(t *testing.T, size int) []*Node {
	t.Helper()
	ids := make([]uint64, size)
	for i := range ids {
		ids[i] = uint64(i + 1)
	}
	g := make([]*Node, size)
	for i, id := range ids {
		g[i] = node(t, Config{ID: id, Peers: ids, Seed: 8743})
	}
	return g
}
func step(t *testing.T, n *Node, m Message) {
	t.Helper()
	if e := n.Step(m); e != nil {
		t.Fatal(e)
	}
}
func advance(t *testing.T, n *Node) Ready {
	t.Helper()
	rd, ok := n.Ready()
	if !ok {
		t.Fatalf("expected Ready for %+v", n.Status())
	}
	n.Advance(rd)
	return rd
}
func drain(t *testing.T, g []*Node, drop func(Message) bool) {
	t.Helper()
	for round := 0; round < 500; round++ {
		var queue []Message
		for _, n := range g {
			for i := 0; i < 100; i++ {
				rd, ok := n.Ready()
				if !ok {
					break
				}
				queue = append(queue, rd.Immediate...)
				queue = append(queue, rd.Messages...)
				n.Advance(rd)
				if i == 99 {
					t.Fatal("undrainable local Ready")
				}
			}
		}
		if len(queue) == 0 {
			return
		}
		for _, m := range queue {
			if drop == nil || !drop(m) {
				step(t, g[m.To-1], m)
			}
		}
	}
	t.Fatal("unbounded network traffic without ticks")
}
func tickGroup(t *testing.T, g []*Node, drop func(Message) bool) {
	for _, n := range g {
		n.Tick()
	}
	drain(t, g, drop)
}
func leaderOf(t *testing.T, g []*Node) *Node {
	t.Helper()
	var leader *Node
	for _, n := range g {
		if n.Status().Role == Leader {
			if leader != nil {
				t.Fatalf("multiple leaders %+v %+v", n.Status(), leader.Status())
			}
			leader = n
		}
	}
	return leader
}
func elect(t *testing.T, g []*Node) *Node {
	t.Helper()
	for range 100 {
		tickGroup(t, g, nil)
		if l := leaderOf(t, g); l != nil {
			return l
		}
	}
	t.Fatal("no leader")
	return nil
}
func TestSingleMemberElection(t *testing.T) {
	g := newGroup(t, 1)
	n := g[0]
	for range 9 {
		tickGroup(t, g, nil)
	}
	if n.Status().Role != Follower {
		t.Fatal("early election")
	}
	for range 11 {
		tickGroup(t, g, nil)
	}
	if s := n.Status(); s.Role != Leader || s.Leader != 1 || s.Term != 1 || s.Vote != 1 {
		t.Fatalf("%+v", s)
	}
}
func TestThreeMembersElectOneLeaderPerTerm(t *testing.T) {
	g := newGroup(t, 3)
	first := elect(t, g).Status()
	for range 80 {
		tickGroup(t, g, nil)
		if l := leaderOf(t, g); l == nil || l.Status().ID != first.ID || l.Status().Term != first.Term {
			t.Fatal("failed to keep leader")
		}
	}
	for _, n := range g {
		if s := n.Status(); s.Leader != first.ID || s.Term != first.Term {
			t.Fatalf("follower %+v leader %+v", s, first)
		}
	}
}
func TestPreVoteProtectsLeaderOnRejoin(t *testing.T) {
	g := newGroup(t, 3)
	first := elect(t, g).Status()
	isolated := first.ID%3 + 1
	cut := func(m Message) bool { return m.From == isolated || m.To == isolated }
	for range 100 {
		tickGroup(t, g, cut)
	}
	if g[isolated-1].Status().Term != first.Term {
		t.Fatal("pre-vote alone advanced term")
	}
	// Even a pre-vote for a much larger term cannot dislodge a live leader.
	step(t, g[first.ID-1], Message{Type: MsgPreVote, From: isolated, To: first.ID, Term: first.Term + 20, Index: 9, LogTerm: first.Term})
	for range 80 {
		tickGroup(t, g, nil)
	}
	for _, n := range g {
		if s := n.Status(); s.Term != first.Term || s.Leader != first.ID {
			t.Fatalf("rejoin disrupted leader %+v -> %+v", first, s)
		}
	}
}
func TestCheckQuorumStepsDown(t *testing.T) {
	g := newGroup(t, 3)
	l := elect(t, g)
	for range 10 {
		l.Tick()
		drain(t, []*Node{l}, func(Message) bool { return true })
	}
	if l.Status().Role == Leader {
		t.Fatal("leader retained authority without a quorum")
	}

}
func TestOutOfDateVoteAndDoubleVoteRefused(t *testing.T) {
	n := node(t, Config{ID: 1, Peers: []uint64{1, 2, 3}, HardState: HardState{Term: 3}, Entries: []Entry{{Index: 1, Term: 1}, {Index: 2, Term: 3}}})
	for _, trial := range []struct {
		from, index, term uint64
		reject            bool
	}{
		{2, 20, 2, true}, {2, 1, 3, true}, {2, 2, 3, false}, {2, 2, 3, false}, {3, 2, 3, true},
	} {
		step(t, n, Message{Type: MsgVote, From: trial.from, To: 1, Term: 4, Index: trial.index, LogTerm: trial.term})
		rd, ok := n.Ready()
		if !ok {
			t.Fatal("no vote response")
		}
		if len(rd.Immediate) != 0 || len(rd.Messages) != 1 || rd.Messages[0].Type != MsgVoteResp || rd.Messages[0].Reject != trial.reject {
			t.Fatalf("trial %+v got %+v", trial, rd)
		}
		if !trial.reject && rd.HardState != (HardState{Term: 4, Vote: trial.from}) {
			t.Fatalf("vote not in durable batch: %+v", rd)
		}
		n.Advance(rd)
	}
}
func TestDeterministicElection(t *testing.T) {
	run := func() []Ready {
		n := node(t, Config{ID: 3, Peers: []uint64{3, 2, 1}, Seed: 55})
		var rounds []Ready
		for range 200 {
			n.Tick()
			rd, ok := n.Ready()
			if ok {
				n.Advance(rd)
			}
			rounds = append(rounds, rd)
		}
		return rounds
	}
	if !reflect.DeepEqual(run(), run()) {
		t.Fatal("election schedule depends on wall time or map order")
	}
}
func TestConfigValidation(t *testing.T) {
	for _, c := range []Config{
		{ID: 1}, {ID: 0, Peers: []uint64{0}}, {ID: 2, Peers: []uint64{1}}, {ID: 1, Peers: []uint64{1, 1}},
		{ID: 1, Peers: []uint64{1}, ElectionTick: 1, HeartbeatTick: 1},
		{ID: 1, Peers: []uint64{1}, HardState: HardState{Term: 1, Commit: 1}},
		{ID: 1, Peers: []uint64{1}, Entries: []Entry{{Index: 2, Term: 1}}},
		{ID: 1, Peers: []uint64{1}, Applied: 1},
	} {
		if _, e := New(c); e == nil {
			t.Fatalf("accepted %+v", c)
		}
	}
}

func TestWireRoundTrip(t *testing.T) {
	for typ := MsgPreVote; typ <= MsgTimeoutNow; typ++ {
		m := Message{Type: typ, From: 1, To: 2, Term: 3, Index: 7, LogTerm: 2, Commit: 6, ReadID: 8, Hint: 2, HintTerm: 1, Reject: true, Force: true, Entries: []Entry{{Index: 8, Term: 3, Data: []byte("value")}}, Snapshot: &Snapshot{Index: 6, Term: 1, Voters: []uint64{1, 2, 3}}}
		if got := FromProto(m.Proto()); !reflect.DeepEqual(got, m) {
			t.Fatalf("%s: %+v", typ, got)
		}
	}
}
func TestReadyRequiresAdvance(t *testing.T) {
	n := newGroup(t, 1)[0]
	for range 20 {
		n.Tick()
	}
	rd, ok := n.Ready()
	if !ok {
		t.Fatal("missing Ready")
	}
	again, ok := n.Ready()
	if !ok || !reflect.DeepEqual(rd, again) {
		t.Fatal("Ready consumed a batch")
	}
	defer func() {
		if recover() == nil {
			t.Fatal("accepted new input while frozen")
		}
	}()
	n.Tick()
}

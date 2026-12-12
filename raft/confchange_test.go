package raft

import (
	"errors"
	"slices"
	"testing"
)

func dynamicGroup(t *testing.T, voters, learners []uint64) []*Node {
	t.Helper()
	g := make([]*Node, len(voters)+len(learners))
	for i := range g {
		g[i] = node(t, Config{ID: uint64(i + 1), Peers: voters, Learners: learners, Seed: 488})
	}
	return g
}
func wantMembers(t *testing.T, n *Node, voters, learners []uint64) {
	t.Helper()
	gotV, gotL := n.Members()
	if !slices.Equal(gotV, voters) || !slices.Equal(gotL, learners) {
		t.Fatalf("n%d got voters=%v learners=%v want %v %v", n.id, gotV, gotL, voters, learners)
	}
}
func mustChange(t *testing.T, n *Node, kind ConfigChangeType, id uint64) {
	t.Helper()
	if e := n.ProposeConfigChange(ConfigChange{Type: kind, ID: id}); e != nil {
		t.Fatalf("n%d change %v/%d: %v", n.id, kind, id, e)
	}
}
func TestLearnerReplicatesButCannotVoteOrFormQuorum(t *testing.T) {
	g := dynamicGroup(t, []uint64{1, 2, 3}, []uint64{4})
	l := elect(t, g)
	learner := g[3]
	if learner.Status().Applied != l.Status().Applied || learner.Status().Vote != 0 {
		t.Fatal("learner absent or voted", learner.Status())
	}
	if !errors.Is(l.TransferLeader(4), ErrInvalidPeer) {
		t.Fatal("selected learner as transfer target")
	}
	old := l.Status().Commit
	if e := l.Propose([]byte("new")); e != nil {
		t.Fatal(e)
	}
	cut := func(m Message) bool { return m.From != 4 && m.To != 4 }
	drain(t, g, cut)
	if learner.Status().LastIndex != old+1 || l.Status().Commit != old {
		t.Fatalf("learner influenced commit %+v %+v", l.Status(), learner.Status())
	}
	requestRead(t, l, "isolated")
	drain(t, g, cut)
	if len(l.reads.pending) == 0 {
		t.Fatal("learner confirmed read quorum")
	}
	for range 12 {
		tickGroup(t, g, cut)
	}
	if l.Status().Role == Leader {
		t.Fatal("learner kept isolated leader alive")
	}
	for range 40 {
		learner.Tick()
	}
	if s := learner.Status(); s.Role != Follower || s.Vote != 0 {
		t.Fatal("learner campaigned", s)
	}
}
func TestCatchUpAndOnlyOneMembershipChange(t *testing.T) {
	g := newGroup(t, 3)
	l := elect(t, g)
	g = append(g, node(t, Config{ID: 4, Peers: []uint64{1, 2, 3}, Learners: []uint64{4}}))
	mustChange(t, l, AddLearner, 4)
	if !errors.Is(l.ProposeConfigChange(ConfigChange{Type: AddLearner, ID: 5}), ErrConfigPending) {
		t.Fatal("two config entries in flight")
	}
	if !errors.Is(l.Propose([]byte("crossing")), ErrConfigPending) {
		t.Fatal("proposal crossed config barrier")
	}
	if !errors.Is(l.TransferLeader(l.id%3+1), ErrConfigPending) {
		t.Fatal("transfer crossed config barrier")
	}
	drain(t, g, func(m Message) bool { return m.To == 4 || m.From == 4 })
	wantMembers(t, l, []uint64{1, 2, 3}, []uint64{4})
	if !errors.Is(l.ProposeConfigChange(ConfigChange{Type: PromoteLearner, ID: 4}), ErrLearnerBehind) {
		t.Fatal("promoted before catch-up")
	}
	for range 3 {
		tickGroup(t, g, nil)
	}
	if p, ok := l.Progress(4); !ok || p.Match != l.log.last() {
		t.Fatalf("learner did not catch up: %+v", p)
	}
	mustChange(t, l, PromoteLearner, 4)
	drain(t, g, nil)
	for _, n := range g {
		wantMembers(t, n, []uint64{1, 2, 3, 4}, nil)
	}
	if l.quorum() != 3 {
		t.Fatal("new quorum", l.quorum())
	}
	if e := l.TransferLeader(4); e != nil {
		t.Fatal(e)
	}
	drain(t, g, nil)
	if leaderOf(t, g) != g[3] {
		t.Fatal("promoted member could not become leader")
	}
}
func TestRemovingLeaderStepsDownOnlyAfterCommit(t *testing.T) {
	g := newGroup(t, 3)
	l := elect(t, g)
	want := slices.DeleteFunc([]uint64{1, 2, 3}, func(id uint64) bool { return id == l.id })
	mustChange(t, l, RemoveMember, l.id)
	if l.Status().Role != Leader {
		t.Fatal("stepped down before replication")
	}
	drain(t, g, nil)
	if l.Status().Role != Follower {
		t.Fatal("removed leader stayed in office")
	}
	for _, n := range g {
		wantMembers(t, n, want, nil)
	}
	next := elect(t, g)
	if next == l {
		t.Fatal("removed voter became leader again")
	}
	for range 40 {
		tickGroup(t, g, nil)
	}
	if l.Status().Role != Follower {
		t.Fatal("removed node campaigned")
	}
}
func TestIsolatedOldLeaderRestartCannotDisruptRemoval(t *testing.T) {
	g := newGroup(t, 3)
	old := elect(t, g)
	oldConfig := Config{ID: old.id, Peers: []uint64{1, 2, 3}, Seed: 71, HardState: old.saved, Applied: old.applied, Entries: slices.Clone(old.log.entries)}
	cut := func(m Message) bool { return m.From == old.id || m.To == old.id }
	var next *Node
	for range 90 {
		tickGroup(t, g, cut)
		for _, n := range g {
			if n != old && n.role == Leader {
				next = n
				break
			}
		}
		if next != nil {
			break
		}
	}
	if next == nil {
		t.Fatal("majority failed to elect")
	}
	mustChange(t, next, RemoveMember, old.id)
	drain(t, g, cut)
	term := next.hard.Term
	g[old.id-1] = node(t, oldConfig)
	for range 100 {
		tickGroup(t, g, nil)
	}
	if leaderOf(t, g) != next || next.hard.Term != term {
		t.Fatal("removed, stale process disrupted current voter set")
	}
	if e := next.Propose([]byte("healthy")); e != nil {
		t.Fatal(e)
	}
	drain(t, g, nil)
	if next.hard.Commit != next.log.last() {
		t.Fatal("surviving majority failed to commit")
	}
}
func TestRestartRebuildsMembershipAtCommitEvenWhenApplicationAlreadyAdvanced(t *testing.T) {
	g := newGroup(t, 3)
	l := elect(t, g)
	g = append(g, node(t, Config{ID: 4, Peers: []uint64{1, 2, 3}, Learners: []uint64{4}}))
	mustChange(t, l, AddLearner, 4)
	drain(t, g, nil)
	snapIndex := l.applied
	mustChange(t, l, PromoteLearner, 4)
	drain(t, g, nil)
	snap, e := l.SnapshotAt(snapIndex)
	if e != nil {
		t.Fatal(e)
	}
	if !slices.Equal(snap.Voters, []uint64{1, 2, 3}) || !slices.Equal(snap.Learners, []uint64{4}) {
		t.Fatal("checkpoint used a later configuration", snap)
	}
	if e := l.Compact(snapIndex); e != nil {
		t.Fatal(e)
	}
	for _, applied := range []uint64{snapIndex, l.applied} {
		restart := node(t, Config{ID: l.id, Peers: []uint64{1, 2, 3}, HardState: l.saved, Entries: l.log.entries, Snapshot: snap, Applied: applied})
		wantMembers(t, restart, []uint64{1, 2, 3, 4}, nil)
		if rd, ok := restart.Ready(); ok {
			restart.Advance(rd)
		}
		wantMembers(t, restart, []uint64{1, 2, 3, 4}, nil)
	}
}
func TestRestartWithUncommittedChangeBlocksAnotherUntilBarrier(t *testing.T) {
	g := newGroup(t, 3)
	l := elect(t, g)
	mustChange(t, l, AddLearner, 4)
	advance(t, l) // Persist locally. No other member has seen this change.
	cfg := Config{ID: l.id, Peers: []uint64{1, 2, 3}, HardState: l.saved, Applied: l.applied, Entries: l.log.entries}
	restarted := node(t, cfg)
	g[l.id-1] = restarted
	wantMembers(t, restarted, []uint64{1, 2, 3}, nil)
	restarted.campaign(false, true)
	electRD := advance(t, restarted)
	other := restarted.id%3 + 1
	step(t, g[other-1], only(t, electRD, other, MsgVote))
	step(t, restarted, only(t, advance(t, g[other-1]), restarted.id, MsgVoteResp))
	if restarted.role != Leader {
		t.Fatal("restart did not win election")
	}
	if !errors.Is(restarted.ProposeConfigChange(ConfigChange{Type: RemoveMember, ID: other}), ErrConfigPending) {
		t.Fatal("overlapped inherited change")
	}
	g = append(g, node(t, Config{ID: 4, Peers: []uint64{1, 2, 3}, Learners: []uint64{4}}))
	drain(t, g, nil)
	wantMembers(t, restarted, []uint64{1, 2, 3}, []uint64{4})
	index := restarted.log.last()
	if !errors.Is(restarted.ProposeConfigChange(ConfigChange{Type: AddLearner, ID: 4}), ErrConfigUnchanged) || restarted.log.last() != index {
		t.Fatal("duplicate retried config produced another entry")
	}
}
func TestReplacementOfUncommittedConfigDoesNotApplyIt(t *testing.T) {
	g := newGroup(t, 3)
	l := elect(t, g)
	mustChange(t, l, AddLearner, 4)
	advance(t, l)
	index := l.log.last()
	other := l.id%3 + 1
	prev, _ := l.Term(index - 1)
	next := l.hard.Term + 1
	step(t, l, Message{Type: MsgApp, From: other, To: l.id, Term: next, Index: index - 1, LogTerm: prev, Commit: index, Entries: []Entry{{Index: index, Term: next}}})
	advance(t, l)
	wantMembers(t, l, []uint64{1, 2, 3}, nil)
}
func TestConfigurationInputValidation(t *testing.T) {
	for _, c := range []Config{
		{ID: 1, Peers: []uint64{1, 2}, Learners: []uint64{2}},
		{ID: 1, Peers: []uint64{1, 2}, Learners: []uint64{3, 3}},
		{ID: 1, Peers: []uint64{1}, HardState: HardState{Term: 1, Commit: 1}, Entries: []Entry{{Index: 1, Term: 1, Kind: EntryConfig, Data: []byte{123}}}},
	} {
		if _, e := New(c); e == nil {
			t.Fatal("accepted invalid membership")
		}
	}
	n := elect(t, newGroup(t, 1))
	for _, c := range []ConfigChange{{Type: RemoveMember, ID: 1}, {Type: PromoteLearner, ID: 2}, {Type: AddLearner, ID: 0}, {Type: 99, ID: 2}} {
		if n.ProposeConfigChange(c) == nil {
			t.Fatal("accepted invalid change", c)
		}
	}
}

func TestSnapshotAndPostCheckpointPromotionToProspectiveLearner(t *testing.T) {
	ids := []uint64{1, 2, 3, 4}
	g := make([]*Node, 4)
	for i := range g {
		g[i] = node(t, Config{ID: uint64(i + 1), Peers: ids[:3], KnownPeers: ids, Seed: 71})
	}
	l := elect(t, g)
	for range 5 {
		if e := l.Propose([]byte("data")); e != nil {
			t.Fatal(e)
		}
		drain(t, g, nil)
	}
	if e := l.Compact(l.applied); e != nil {
		t.Fatal(e)
	}
	mustChange(t, l, AddLearner, 4)
	drain(t, g, nil)
	wantMembers(t, g[3], ids[:3], ids[3:])
	if g[3].Status().FirstIndex != 7 || g[3].Status().Applied != l.applied {
		t.Fatalf("checkpoint did not seed joining learner: %+v", g[3].Status())
	}
	mustChange(t, l, PromoteLearner, 4)
	drain(t, g, nil)
	wantMembers(t, g[3], ids, nil)
	if e := l.TransferLeader(4); e != nil {
		t.Fatal(e)
	}
	drain(t, g, nil)
	if leaderOf(t, g) != g[3] {
		t.Fatal("promoted replica could not become leader")
	}
}
func TestVoterSetRebuiltFromSnapshotWithoutBootstrap(t *testing.T) {
	n := node(t, Config{ID: 4, Snapshot: Snapshot{Index: 6, Term: 2, Voters: []uint64{1, 2, 3, 4}}, HardState: HardState{Term: 3, Commit: 6}, Applied: 6})
	wantMembers(t, n, []uint64{1, 2, 3, 4}, nil)
}

// A newly promoted replica can acknowledge the promotion entry while its
// durable commit still stops just before it. If the old leader immediately
// removes itself from a three-voter group, the second survivor must have
// learned that it can vote. Otherwise a healed two-node group cannot elect.
func TestRemovalWaitsForPromotedSurvivorToKnowItCanVote(t *testing.T) {
	g := dynamicGroup(t, []uint64{1, 2}, []uint64{3})
	l := elect(t, g)
	mustChange(t, l, PromoteLearner, 3)
	promotion := l.log.last()
	drain(t, g, func(m Message) bool { return m.To == 3 && m.Commit >= promotion })
	if p, ok := l.Progress(3); !ok || p.Match != promotion {
		t.Fatal("learner did not first acknowledge the log", p)
	}
	wantMembers(t, g[2], []uint64{1, 2}, []uint64{3})
	if e := l.ProposeConfigChange(ConfigChange{Type: RemoveMember, ID: l.id}); !errors.Is(e, ErrConfigPending) {
		t.Fatalf("removal raced promotion notice: %v", e)
	}
	tickGroup(t, g, nil)
	wantMembers(t, g[2], []uint64{1, 2, 3}, nil)
	mustChange(t, l, RemoveMember, l.id)
	drain(t, g, nil)
	if next := elect(t, g); next == l {
		t.Fatal("removed leader remained active")
	}
}

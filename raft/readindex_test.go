package raft

import (
	"bytes"
	"errors"
	"testing"
)

func requestRead(t *testing.T, n *Node, ctx string) {
	t.Helper()
	if e := n.ReadIndex([]byte(ctx)); e != nil {
		t.Fatal(e)
	}
}
func ackRead(t *testing.T, n *Node, id, round uint64) {
	t.Helper()
	step(t, n, Message{Type: MsgHeartbeatResp, From: id, To: n.id, Term: n.hard.Term, ReadID: round})
}
func TestReadIndexWaitsForQuorumAndCoalesces(t *testing.T) {
	g := newGroup(t, 5)
	l := elect(t, g)
	a, b := l.id%5+1, (l.id+1)%5+1
	term := l.Status().Term
	for range 4 {
		requestRead(t, l, "batch")
	}
	rd := advance(t, l)
	if len(rd.ReadStates) != 0 || len(rd.Messages) != 4 {
		t.Fatalf("expected one heartbeat per follower: %+v", rd)
	}
	one := only(t, rd, a, MsgHeartbeat).ReadID
	if one == 0 {
		t.Fatal("no read round")
	}
	ackRead(t, l, a, one)
	ackRead(t, l, a, one)
	ackRead(t, l, b, 0)
	step(t, l, Message{Type: MsgHeartbeatResp, From: b, To: l.id, Term: term, ReadID: one, Reject: true})
	if rd, ok := l.Ready(); ok {
		t.Fatalf("read answered by duplicate or unrelated responses %+v", rd)
	}
	ackRead(t, l, b, one)
	rd = advance(t, l)
	if len(rd.ReadStates) != 4 {
		t.Fatalf("reads %+v", rd.ReadStates)
	}
	for _, rs := range rd.ReadStates {
		if rs.Err != nil || rs.Index != l.Status().Commit || string(rs.Context) != "batch" {
			t.Fatal(rs)
		}
	}
}
func TestLaterReadCannotReuseOldHeartbeat(t *testing.T) {
	l := elect(t, newGroup(t, 3))
	f := l.id%3 + 1
	requestRead(t, l, "first")
	one := only(t, advance(t, l), f, MsgHeartbeat).ReadID
	requestRead(t, l, "second")
	two := only(t, advance(t, l), f, MsgHeartbeat).ReadID
	if two <= one {
		t.Fatal("rounds not monotonic")
	}
	ackRead(t, l, f, one)
	if rd := advance(t, l); len(rd.ReadStates) != 1 || string(rd.ReadStates[0].Context) != "first" {
		t.Fatalf("late ack covered a newer read: %+v", rd)
	}
	ackRead(t, l, f, two)
	if rd := advance(t, l); len(rd.ReadStates) != 1 || string(rd.ReadStates[0].Context) != "second" {
		t.Fatal(rd)
	}
}
func TestFreshHeartbeatQuorumCoversEarlierPendingReads(t *testing.T) {
	l := elect(t, newGroup(t, 5))
	a, b := l.id%5+1, (l.id+1)%5+1
	requestRead(t, l, "first")
	one := only(t, advance(t, l), a, MsgHeartbeat).ReadID
	requestRead(t, l, "second")
	two := only(t, advance(t, l), a, MsgHeartbeat).ReadID
	ackRead(t, l, a, two)
	ackRead(t, l, b, two)
	if rd := advance(t, l); len(rd.ReadStates) != 2 {
		t.Fatal("read behind a dropped heartbeat remained blocked")
	}
	ackRead(t, l, b, one)
	if rd, ok := l.Ready(); ok {
		t.Fatal("emitted duplicate read", rd)
	}
}
func TestNewLeaderNeedsCurrentTermCommit(t *testing.T) {
	l := leaderWithPrefix(t, termEntries(3, 4), nil)
	requestRead(t, l, "old-state")
	rd := advance(t, l)
	if len(rd.ReadStates) != 0 {
		t.Fatal("read before current-term commitment")
	}
	for _, m := range rd.Messages {
		if m.ReadID != 0 {
			t.Fatal("premature barrier")
		}
	}
	ackRead(t, l, 2, 1)
	if rd, ok := l.Ready(); ok && len(rd.ReadStates) > 0 {
		t.Fatal("read before barrier")
	}
	step(t, l, Message{Type: MsgAppResp, From: 2, To: 1, Term: 7, Index: 3})
	rd = advance(t, l)
	round := only(t, rd, 2, MsgHeartbeat).ReadID
	if round == 0 || len(rd.ReadStates) != 0 || len(rd.CommittedEntries) != 3 {
		t.Fatal(rd)
	}
	ackRead(t, l, 2, round)
	rd = advance(t, l)
	if len(rd.ReadStates) != 1 || rd.ReadStates[0].Index != 3 || l.Status().Applied < 3 {
		t.Fatal(rd)
	}
}
func TestDeposedLeaderFailsPendingReads(t *testing.T) {
	l := elect(t, newGroup(t, 3))
	f := l.id%3 + 1
	requestRead(t, l, "sent")
	advance(t, l)
	requestRead(t, l, "queued")
	step(t, l, Message{Type: MsgHeartbeat, From: f, To: l.id, Term: l.hard.Term + 1})
	rd := advance(t, l)
	if len(rd.ReadStates) != 2 {
		t.Fatal("lost read callbacks", rd)
	}
	for _, rs := range rd.ReadStates {
		if !errors.Is(rs.Err, ErrNotLeader) || rs.Index != 0 {
			t.Fatal("deposed leader returned a read", rs)
		}
	}
	if !errors.Is(l.ReadIndex([]byte("lost")), ErrNotLeader) {
		t.Fatal("follower admitted read")
	}
}
func TestSingleNodeReadBarrierAndContextOwnership(t *testing.T) {
	l := elect(t, newGroup(t, 1))
	ctx := []byte("token")
	if e := l.ReadIndex(ctx); e != nil {
		t.Fatal(e)
	}
	ctx[0] = 'X'
	rd := advance(t, l)
	if len(rd.ReadStates) != 1 || !bytes.Equal(rd.ReadStates[0].Context, []byte("token")) || rd.ReadStates[0].Index != l.Status().Applied {
		t.Fatal(rd)
	}
}
func TestReadRetriesLostHeartbeat(t *testing.T) {
	l := elect(t, newGroup(t, 3))
	f := l.id%3 + 1
	requestRead(t, l, "lost")
	round := only(t, advance(t, l), f, MsgHeartbeat).ReadID
	l.Tick()
	if retry := only(t, advance(t, l), f, MsgHeartbeat).ReadID; retry != round {
		t.Fatalf("lost read round: %d %d", round, retry)
	}
	ackRead(t, l, f, round)
	if rd := advance(t, l); len(rd.ReadStates) != 1 {
		t.Fatal(rd)
	}
}
func TestTransferLeaderCatchesTargetUpFirst(t *testing.T) {
	g := newGroup(t, 3)
	l := elect(t, g)
	oldTerm := l.hard.Term
	target := l.id%3 + 1
	for i := 0; i < 12; i++ {
		if e := l.Propose([]byte{byte(i)}); e != nil {
			t.Fatal(e)
		}
		drain(t, g, func(m Message) bool { return m.To == target || m.From == target })
	}
	if g[target-1].Status().LastIndex >= l.Status().LastIndex {
		t.Fatal("target already caught up")
	}
	if e := l.TransferLeader(target); e != nil {
		t.Fatal(e)
	}
	if !errors.Is(l.Propose([]byte("late")), ErrTransfer) {
		t.Fatal("proposal entered during transfer")
	}
	seen := false
	for range 30 {
		tickGroup(t, g, func(m Message) bool {
			if m.Type == MsgTimeoutNow {
				if g[target-1].Status().Stable != l.Status().LastIndex {
					t.Fatal("TimeoutNow sent before catch-up")
				}
				seen = true
			}
			return false
		})
		if leader := leaderOf(t, g); leader != nil && leader.id == target {
			break
		}
	}
	leader := leaderOf(t, g)
	if !seen || leader == nil || leader.id != target || leader.hard.Term != oldTerm+1 {
		t.Fatal("handoff failed")
	}
	if leader.Status().Commit < 14 {
		t.Fatal("handoff lost committed prefix")
	}
}
func TestTransferTimeoutRestoresProposalAdmission(t *testing.T) {
	g := newGroup(t, 3)
	l := elect(t, g)
	target := l.id%3 + 1
	if !errors.Is(l.TransferLeader(9), ErrInvalidPeer) || !errors.Is(l.TransferLeader(l.id), ErrInvalidPeer) {
		t.Fatal("invalid target")
	}
	if e := l.TransferLeader(target); e != nil {
		t.Fatal(e)
	}
	for range 12 {
		tickGroup(t, g, func(m Message) bool { return m.To == target || m.From == target })
	}
	if e := l.Propose([]byte("resumed")); e != nil {
		t.Fatal(e)
	}
}
func TestStaleTimeoutNowIgnored(t *testing.T) {
	g := newGroup(t, 3)
	l := elect(t, g)
	f := g[l.id%3]
	s := f.Status()
	step(t, f, Message{Type: MsgTimeoutNow, From: l.id, To: f.id, Term: s.Term, Index: s.LastIndex + 1, LogTerm: s.Term})
	if f.Status() != s {
		t.Fatal("stale timeout now changed state")
	}
}

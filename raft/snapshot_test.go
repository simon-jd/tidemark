package raft

import (
	"errors"
	"testing"
)

func TestLaggingFollowerInstallsSnapshotAndContinues(t *testing.T) {
	g := newGroup(t, 3)
	l := elect(t, g)
	id := l.id%3 + 1
	f := g[id-1]
	cut := func(m Message) bool { return m.To == id || m.From == id }
	for range 15 {
		if e := l.Propose([]byte("value")); e != nil {
			t.Fatal(e)
		}
		drain(t, g, cut)
	}
	if f.Status().LastIndex != 1 || l.Status().Applied != 16 {
		t.Fatal(f.Status(), l.Status())
	}
	if e := l.Compact(17); !errors.Is(e, ErrCompact) {
		t.Fatal("compacted beyond applied")
	}
	if e := l.Compact(16); e != nil {
		t.Fatal(e)
	}
	if _, ok := l.Entry(16); ok {
		t.Fatal("checkpoint entry was retained")
	}
	if term, ok := l.Term(16); !ok || term != l.Status().Term {
		t.Fatal("checkpoint boundary term lost")
	}
	var snap Message
	for attempts := 0; attempts < 30 && snap.Type == 0; attempts++ {
		tickGroup(t, g, func(m Message) bool {
			if m.Type == MsgSnap && m.To == id {
				snap = m
				return true
			}
			return false
		})
	}
	if snap.Snapshot == nil || snap.Snapshot.Index != 16 {
		t.Fatalf("no snapshot: %+v", snap)
	}
	if p, _ := l.Progress(id); p.State != SnapshotState || p.SnapshotIndex != 16 {
		t.Fatal(p)
	}
	step(t, f, snap)
	rd, ok := f.Ready()
	if !ok || rd.Snapshot == nil || rd.Snapshot.Index != 16 || len(rd.Immediate) != 0 || len(rd.Entries) != 0 || len(rd.CommittedEntries) != 0 {
		t.Fatalf("bad snapshot batch %+v", rd)
	}
	if f.Status().Applied != 1 {
		t.Fatal("applied before durable install")
	}
	reply := only(t, rd, l.id, MsgSnapResp)
	f.Advance(rd)
	if f.Status().Applied != 16 || f.Status().Stable != 16 || f.Status().Commit != 16 {
		t.Fatal(f.Status())
	}
	step(t, l, reply)
	if e := l.Propose([]byte("after")); e != nil {
		t.Fatal(e)
	}
	drain(t, g, nil)
	for _, n := range g {
		entry, ok := n.Entry(17)
		if !ok || string(entry.Data) != "after" || n.Status().Applied != 17 {
			t.Fatal(n.Status())
		}
	}
}
func TestSnapshotRetryAfterDropAndReject(t *testing.T) {
	g := newGroup(t, 3)
	l := elect(t, g)
	id := l.id%3 + 1
	for range 2 {
		if e := l.Propose([]byte("a")); e != nil {
			t.Fatal(e)
		}
		drain(t, g, func(m Message) bool { return m.To == id || m.From == id })
	}
	if e := l.Compact(l.Status().Applied); e != nil {
		t.Fatal(e)
	}
	count := 0
	for range 50 {
		tickGroup(t, g, func(m Message) bool {
			if m.Type == MsgSnap && m.To == id {
				count++
				if count == 2 {
					step(t, l, Message{Type: MsgSnapResp, From: id, To: l.id, Term: m.Term, Index: m.Index, Reject: true})
				}
				return count <= 2
			}
			return false
		})
	}
	if count < 3 || g[id-1].Status().Applied != 3 {
		t.Fatalf("failed to retry dropped or rejected snapshot %d %+v", count, g[id-1].Status())
	}
}
func TestMatchingSnapshotRetainsAcknowledgedSuffix(t *testing.T) {
	n := node(t, Config{ID: 2, Peers: []uint64{1, 2, 3}, HardState: HardState{Term: 3, Commit: 1}, Applied: 1, Entries: termEntries(1, 2, 3, 3)})
	step(t, n, Message{Type: MsgSnap, From: 1, To: 2, Term: 4, Index: 3, Snapshot: &Snapshot{Index: 3, Term: 3}})
	rd := advance(t, n)
	if rd.Snapshot != nil || len(rd.CommittedEntries) != 2 || n.Status().LastIndex != 4 {
		t.Fatalf("matching suffix discarded: %+v", rd)
	}
	step(t, n, Message{Type: MsgSnap, From: 1, To: 2, Term: 4, Index: 2, Snapshot: &Snapshot{Index: 2, Term: 2}})
	rd = advance(t, n)
	if rd.Snapshot != nil || n.Status().Applied != 3 || only(t, rd, 1, MsgSnapResp).Reject {
		t.Fatal("stale checkpoint rolled state back")
	}
}
func TestRestartReplaysOnlyUnappliedSuffix(t *testing.T) {
	n := node(t, Config{ID: 1, Peers: []uint64{1, 2, 3}, HardState: HardState{Term: 3, Commit: 6}, Applied: 4, Snapshot: Snapshot{Index: 4, Term: 2}, Entries: termEntries(1, 2, 2, 2, 3, 3, 3)[4:]})
	rd := advance(t, n)
	if rd.Snapshot != nil || len(rd.Entries) != 0 || len(rd.CommittedEntries) != 2 || rd.CommittedEntries[0].Index != 5 || n.Status().Applied != 6 {
		t.Fatal(rd)
	}
}

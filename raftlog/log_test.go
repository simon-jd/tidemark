package raftlog

import (
	"bytes"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/simon-jd/tidemark/raft"
	"github.com/simon-jd/tidemark/vfs"
)

func check(t *testing.T, e error) {
	t.Helper()
	if e != nil {
		t.Fatal(e)
	}
}
func open(t *testing.T, f vfs.FS, segmentSize int64) *Log {
	t.Helper()
	l, e := OpenWithOptions(f, "wal", Options{SegmentSize: segmentSize})
	check(t, e)
	return l
}
func batch(start, end, term, commit uint64) raft.Ready {
	rd := raft.Ready{HardState: raft.HardState{Term: term, Vote: term%3 + 1, Commit: commit}}
	for i := start; i <= end; i++ {
		rd.Entries = append(rd.Entries, raft.Entry{Term: term, Index: i, Data: []byte(fmt.Sprintf("entry-%03d", i))})
	}
	return rd
}
func segments(t *testing.T, f vfs.FS) []string {
	t.Helper()
	names, e := f.List("wal")
	check(t, e)
	return slices.DeleteFunc(names, func(n string) bool { return !strings.HasSuffix(n, ".wal") })
}
func TestPersistAndRecoverSuffix(t *testing.T) {
	m := vfs.NewMem()
	l := open(t, m, 128)
	first := batch(1, 22, 1, 12)
	second := batch(13, 19, 4, 18)
	check(t, l.Save(first))
	check(t, l.Save(second))
	m.Crash()
	l = open(t, m, 128)
	hs, entries, snap := l.State()
	expected := append(first.Entries[:12:12], second.Entries...)
	if hs != second.HardState || !reflect.DeepEqual(entries, expected) || snap.Index != 0 {
		t.Fatalf("recovered %+v entries=%+v snap=%+v", hs, entries, snap)
	}
	if len(segments(t, m)) < 2 {
		t.Fatal("did not split WAL")
	}
	check(t, l.Close())
}
func TestTornTailAndOlderCorruption(t *testing.T) {
	for _, fault := range []string{"length", "crc", "short", "early", "committed"} {
		t.Run(fault, func(t *testing.T) {
			f := vfs.NewMem()
			l := open(t, f, 80)
			commit := uint64(8)
			if fault == "committed" {
				commit = 10
			}
			check(t, l.Save(batch(1, 10, 1, commit)))
			check(t, l.Close())
			names := segments(t, f)
			if len(names) < 2 {
				t.Fatal(names)
			}
			i := len(names) - 1
			if fault == "early" {
				i = 0
			}
			path := filepath.Join("wal", names[i])
			p, e := vfs.ReadFile(f, path)
			check(t, e)
			switch fault {
			case "length":
				p = append(p, 0xf0, 0xff, 0xff, 0xff, 0, 0, 0, 0)
			case "crc", "early", "committed":
				p[len(p)-1] ^= 1
			case "short":
				p = p[:len(p)-2]
			}
			check(t, vfs.WriteFile(f, path, p))
			f.Crash()
			l, e = Open(f, "wal")
			if fault == "early" || fault == "committed" {
				if !errors.Is(e, ErrCorrupt) {
					t.Fatalf("expected corruption, got %v", e)
				}
				return
			}
			check(t, e)
			_, entries, _ := l.State()
			want := 9
			if fault == "length" {
				want = 10
			}
			if len(entries) != want {
				t.Fatalf("got %d, want %d", len(entries), want)
			}
			info, e := f.Stat(path)
			check(t, e)
			if info.Size() >= int64(len(p)) {
				t.Fatal("tail not truncated")
			}
			check(t, l.Save(batch(uint64(want+1), 12, 2, 12)))
			f.Crash()
			_, entries, _ = open(t, f, 0).State()
			if len(entries) != 12 {
				t.Fatal("append after recovery failed")
			}
		})
	}
}
func TestRepliesRequireDurableVoteAndAppend(t *testing.T) {
	for _, typ := range []raft.MessageType{raft.MsgVote, raft.MsgApp} {
		t.Run(typ.String(), func(t *testing.T) {
			mem := vfs.NewMem()
			var events []string
			f := vfs.NewFault(mem, func(op, path string) error { events = append(events, op+" "+path); return nil })
			l := open(t, f, 0)
			events = nil
			n, e := raft.New(raft.Config{ID: 2, Peers: []uint64{1, 2, 3}})
			check(t, e)
			m := raft.Message{Type: typ, From: 1, To: 2, Term: 1}
			if typ == raft.MsgApp {
				m.Entries = batch(1, 3, 1, 2).Entries
				m.Commit = 2
			}
			check(t, n.Step(m))
			rd, ok := n.Ready()
			if !ok || len(rd.Immediate) != 0 || len(rd.Messages) != 1 || rd.Messages[0].Reject {
				t.Fatalf("reply did not wait for storage %+v", rd)
			}
			check(t, l.Save(rd))
			events = append(events, "reply")
			n.Advance(rd)
			need := []string{"sync wal/HARD.tmp", "rename wal/HARD", "sync wal"}
			for _, target := range need {
				i := slices.Index(events, target)
				if i < 0 {
					t.Fatalf("missing %v: %v", target, events)
				}
				events = events[i+1:]
			}
			if events[len(events)-1] != "reply" {
				t.Fatal(events)
			}
			mem.Crash()
			hs, entries, _ := open(t, mem, 0).State()
			if hs != rd.HardState || !reflect.DeepEqual(entries, m.Entries) {
				t.Fatalf("reply preceded persistence: %+v %+v", hs, entries)
			}
		})
	}
}
func TestHardStateTornOrCorrupt(t *testing.T) {
	m := vfs.NewMem()
	l := open(t, m, 0)
	check(t, l.Save(batch(1, 2, 1, 2)))
	check(t, l.Close())
	path := "wal/HARD"
	p, e := vfs.ReadFile(m, path)
	check(t, e)
	p[12] ^= 1
	check(t, vfs.WriteFile(m, path, p))
	if _, e := Open(m, "wal"); !errors.Is(e, ErrCorrupt) {
		t.Fatal(e)
	}
}
func TestCompactOnlyThroughDurableCheckpoint(t *testing.T) {
	m := vfs.NewMem()
	l := open(t, m, 80)
	check(t, l.Save(batch(1, 12, 1, 10)))
	meta := raft.Snapshot{Index: 8, Term: 1, Voters: []uint64{1, 2, 3}}
	old := segments(t, m)
	if e := l.Compact(meta, 7); e == nil {
		t.Fatal("compaction crossed durable applied")
	}
	if !reflect.DeepEqual(old, segments(t, m)) {
		t.Fatal("WAL disappeared before durable checkpoint")
	}
	bad := meta
	bad.Term = 2
	if e := l.Compact(bad, 8); e == nil {
		t.Fatal("wrong checkpoint term")
	}
	check(t, l.Compact(meta, 8))
	if len(segments(t, m)) >= len(old) {
		t.Fatal("obsolete segments retained")
	}
	m.Crash()
	hs, entries, snap := open(t, m, 80).State()
	if hs.Commit != 10 || len(entries) != 4 || entries[0].Index != 9 || !reflect.DeepEqual(meta, snap) {
		t.Fatalf("bad compaction recovery: %+v %+v %+v", hs, entries, snap)
	}
}
func TestCompactDoesNotResurrectRejectedSuffix(t *testing.T) {
	m := vfs.NewMem()
	l := open(t, m, 80)
	check(t, l.Save(batch(1, 19, 1, 2)))
	check(t, l.Save(batch(3, 8, 2, 8)))
	check(t, l.Compact(raft.Snapshot{Index: 8, Term: 2}, 8))
	m.Crash()
	_, entries, _ := open(t, m, 80).State()
	if len(entries) != 0 {
		t.Fatalf("old physical WAL tail resurrected: %+v", entries)
	}
}
func TestCompactionCrashOrder(t *testing.T) {
	for cut := 1; cut <= 16; cut++ {
		t.Run(fmt.Sprint(cut), func(t *testing.T) {
			m := vfs.NewMem()
			check(t, open(t, m, 80).Save(batch(1, 12, 1, 10)))
			syncDone := false
			enabled := false
			count := 0
			injected := errors.New("power lost")
			f := vfs.NewFault(m, func(op, path string) error {
				if !enabled {
					return nil
				}
				if op == "remove" && !syncDone {
					t.Fatal("removed WAL before snapshot metadata sync")
				}
				count++
				if count == cut {
					return injected
				}
				if op == "sync" && path == "wal" {
					syncDone = true
				}
				return nil
			})
			l := open(t, f, 80)
			enabled = true
			e := l.Compact(raft.Snapshot{Index: 10, Term: 1}, 10)
			if e != nil && !errors.Is(e, injected) {
				t.Fatal(e)
			}
			m.Crash()
			h, entries, s := open(t, m, 80).State()
			if h.Commit != 10 || s.Index != 0 && s.Index != 10 || s.Index+uint64(len(entries)) != 12 {
				t.Fatalf("cut %d changed visible log %+v %+v %+v", cut, h, entries, s)
			}
		})
	}
}
func TestStorageErrorsAreFatalAndRecoverable(t *testing.T) {
	for cut := 1; cut <= 20; cut++ {
		m := vfs.NewMem()
		check(t, open(t, m, 125).Save(batch(1, 5, 1, 4)))
		on := false
		calls := 0
		injected := errors.New("media failure")
		f := vfs.NewFault(m, func(op, path string) error {
			if on {
				calls++
				if calls == cut {
					return injected
				}
			}
			return nil
		})
		l := open(t, f, 125)
		on = true
		e := l.Save(batch(5, 12, 3, 11))
		if e != nil {
			if !errors.Is(e, injected) || !errors.Is(l.Save(batch(5, 12, 3, 11)), injected) {
				t.Fatal("storage still accepts writes", e)
			}
		}
		m.CrashTorn(11)
		h, entries, _ := open(t, m, 125).State()
		if h.Commit < 4 || h.Commit > uint64(len(entries)) || !bytes.Equal(entries[3].Data, []byte("entry-004")) {
			t.Fatalf("cut %d irrecoverable %+v %+v", cut, h, entries)
		}
		if h.Term < entries[len(entries)-1].Term {
			t.Fatal("recovery forgot term of persisted entry")
		}
	}
}
func TestMissingSegmentRefusesOpen(t *testing.T) {
	m := vfs.NewMem()
	l := open(t, m, 80)
	check(t, l.Save(batch(1, 10, 1, 8)))
	check(t, l.Close())
	check(t, m.Remove(filepath.Join("wal", segments(t, m)[1])))
	if _, e := Open(m, "wal"); !errors.Is(e, ErrCorrupt) {
		t.Fatal(e)
	}

}

func TestOneSyncPerEntryGroup(t *testing.T) {
	mem := vfs.NewMem()
	syncs := 0
	f := vfs.NewFault(mem, func(op, path string) error {
		if op == "sync" && strings.HasSuffix(path, ".wal") {
			syncs++
		}
		return nil
	})
	l := open(t, f, 0)
	check(t, l.Save(batch(1, 100, 1, 0)))
	if syncs != 1 {
		t.Fatalf("one Ready caused %d WAL syncs", syncs)
	}
}
func TestRefuseHardStateRegressions(t *testing.T) {
	mem := vfs.NewMem()
	l := open(t, mem, 0)
	check(t, l.Save(batch(1, 4, 3, 3)))
	for _, r := range []raft.Ready{
		batch(4, 6, 2, 4), batch(4, 4, 3, 2), batch(3, 4, 4, 4), batch(6, 7, 4, 7),
		{HardState: raft.HardState{Term: 3, Vote: 2, Commit: 3}},
	} {
		if e := l.Save(r); !errors.Is(e, ErrInvalid) {
			t.Fatalf("accepted invalid transition %+v (%v)", r, e)
		}
	}
}

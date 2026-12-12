package raftlog

import (
	"errors"
	"slices"
	"testing"

	"github.com/simon-jd/tidemark/raft"
	"github.com/simon-jd/tidemark/vfs"
)

// A single voter lets each power cut isolate exactly one Ready boundary.
// The prospective learner needs no transport until after its addition.
func TestConfigRecoveryBeforeAndAfterCommit(t *testing.T) {
	for _, cut := range []string{"before-commit", "after-commit", "after-snapshot"} {
		t.Run(cut, func(t *testing.T) {
			disk := vfs.NewMem()
			l := open(t, disk, 96)
			boot := func(applied uint64) *raft.Node {
				h, entries, snap := l.State()
				n, e := raft.New(raft.Config{ID: 1, Peers: []uint64{1}, KnownPeers: []uint64{1, 2}, HardState: h, Snapshot: snap, Entries: entries, Applied: applied})
				check(t, e)
				return n
			}
			save := func(n *raft.Node) raft.Ready {
				r, ok := n.Ready()
				if !ok {
					t.Fatal("no durable work")
				}
				check(t, l.Save(r))
				n.Advance(r)
				return r
			}
			elect := func(n *raft.Node) {
				for range 20 {
					n.Tick()
					if n.Status().Role == raft.Leader {
						return
					}
				}
				t.Fatal("failed to elect sole voter")
			}
			n := boot(0)
			elect(n)
			save(n)
			save(n)
			add := raft.ConfigChange{Type: raft.AddLearner, ID: 2}
			check(t, n.ProposeConfigChange(add))
			save(n)
			applied := uint64(1)
			if cut != "before-commit" {
				save(n)
				applied = 2
				if cut == "after-snapshot" {
					meta, e := n.SnapshotAt(applied)
					check(t, e)
					check(t, l.Compact(meta, applied))
					check(t, n.Compact(applied))
				}
			}
			disk.Crash()
			l = open(t, disk, 96)
			n = boot(applied)
			voters, learners := n.Members()
			if !slices.Equal(voters, []uint64{1}) || ((cut == "before-commit") != (len(learners) == 0)) {
				t.Fatal("wrong role after restart", voters, learners)
			}
			elect(n)
			if !errors.Is(n.ProposeConfigChange(add), raft.ErrConfigPending) {
				t.Fatal("admitted change before resolving old term")
			}
			save(n)
			save(n)
			_, learners = n.Members()
			if !slices.Equal(learners, []uint64{2}) {
				t.Fatal("learner lost", learners)
			}
			before := n.Status().LastIndex
			if !errors.Is(n.ProposeConfigChange(add), raft.ErrConfigUnchanged) || n.Status().LastIndex != before {
				t.Fatal("replayed addition after crash")
			}
		})
	}
}

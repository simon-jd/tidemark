package sim

import (
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"

	"github.com/simon-jd/tidemark/raft"
	"github.com/simon-jd/tidemark/raftlog"
	"github.com/simon-jd/tidemark/vfs"
)

var errSync = errors.New("injected fsync failure")

type image struct {
	meta  raft.Snapshot
	files []file
}
type file struct {
	name string
	data []byte
}

func imageDir(idx uint64) string { return fmt.Sprintf("image-%d", idx) }
func capture(f vfs.FS, meta raft.Snapshot) *image {
	dir := imageDir(meta.Index)
	names, err := f.List(dir)
	must(err)
	out := &image{meta: meta}
	for _, n := range names {
		b, err := vfs.ReadFile(f, filepath.Join(dir, n))
		must(err)
		out.files = append(out.files, file{n, b})
	}
	return out
}
func clean(f vfs.FS, dir string) {
	names, e := f.List(dir)
	if errors.Is(e, fs.ErrNotExist) {
		return
	}
	must(e)
	for _, n := range names {
		must(f.Remove(filepath.Join(dir, n)))
	}
	must(vfs.SyncDir(f, dir))
	must(f.Remove(dir))
	must(vfs.SyncDir(f, "."))
}
func (i *image) install(f vfs.FS, dir string) error {
	if e := f.MkdirAll(dir); e != nil {
		return e
	}
	for _, v := range i.files {
		if e := vfs.WriteFile(f, filepath.Join(dir, v.name), v.data); e != nil {
			return e
		}
	}
	return vfs.SyncDir(f, dir)
}
func (s *system) boot(p *peer) {
	p.epoch++
	p.failAt = 0
	p.fs = vfs.NewFault(p.disk, func(op, _ string) error {
		if op == "sync" && p.failAt > 0 {
			p.failAt--
			if p.failAt == 0 {
				return errSync
			}
		}
		return nil
	})
	log, e := raftlog.Open(p.fs, "wal")
	must(e)
	p.log = log
	hs, ents, snap := log.State()
	if hs.Commit < p.highCommit || hs.Commit < p.highApplied || hs.Term < p.stable.Term {
		violation("Monotonicity", "node %d restart hard=%+v durable commit=%d applied=%d", p.id, hs, p.highCommit, p.highApplied)
	}
	p.snapshot = snap
	p.stable = hs
	p.highCommit = hs.Commit
	p.stableLast = snap.Index + uint64(len(ents))
	p.last = raft.Status{}
	p.reads = map[uint64]readTicket{}
	p.readAcks = [6]uint64{}
	p.latestRound = 0
	p.pending = map[uint64]proposal{}
	s.resetPrefix(p, snap)
	s.recordEntries(p, ents)
	if snap.Index > 0 {
		p.lastImage = capture(p.fs, snap)
	}
	p.machine = s.workload.open(p.fs, "state")
	// Recover through the durable commit before rejoining the network. A
	// WAL-free application is allowed to have lost its volatile memtable.
	if p.machine.applied() < snap.Index {
		s.restore(p, p.lastImage)
	}
	if p.machine.applied() > hs.Commit {
		violation("StateMachineSafety", "application ahead of commit")
	}
	for next := p.machine.applied() + 1; next <= hs.Commit; next++ {
		entry := ents[next-snap.Index-1]
		s.checkApplication(p, entry)
		_, err := p.machine.apply(entry)
		must(err)
		s.report.Replays++
	}
	// Exercise empty, partial and full replication windows. All binaries,
	// including mutation builds, use the same seed-dependent limits.
	packetBytes := []int{48, 128, 1024, 256 << 10}[s.Seed%4]
	p.node, e = raft.New(raft.Config{MaxBytes: packetBytes, ID: p.id, Seed: s.Seed + uint64(p.epoch)*0x9087, Peers: s.ids, HardState: hs, Entries: ents, Snapshot: snap, Applied: p.machine.applied()})
	must(e)
	s.drive(p)
}
func (s *system) crash(p *peer) {
	if s.Trace != nil {
		s.trace("  crash n=%d epoch=%d", p.id, p.epoch)
	}
	// If power is cut in a pending fsync, stop just as the file calls Sync.
	// A torn tail is then selected from the real WAL bytes in the page cache.
	if p.busy != nil && p.busy.Snapshot == nil && p.failAt == 0 {
		p.failAt = 1
		_ = p.log.Save(*p.busy)
	}
	extra := 0
	if s.chance("torn", 2) {
		extra = 1 + s.rng.IntN(79)
	}
	p.disk.CrashTorn(extra)
	p.node = nil
	p.machine = nil
	p.log = nil
	p.busy = nil
	p.waiting = nil
	p.incoming = nil
	p.lastImage = nil
	s.add(event{kind: restart, node: p.id, epoch: p.epoch}, 10+s.rng.IntN(300))
}
func (s *system) restore(p *peer, img *image) {
	clean(p.fs, "state")
	must(img.install(p.fs, "state"))
	p.machine = s.workload.open(p.fs, "state")
	if p.machine.applied() != img.meta.Index {
		violation("SnapshotSafety", "n=%d expected %d, got %d", p.id, img.meta.Index, p.machine.applied())
	}
}
func (s *system) synced(p *peer) {
	r := *p.busy
	if s.enabled("fsync") && s.rng.IntN(420) == 0 {
		p.failAt = 1 + s.rng.IntN(3)
	}
	if r.Snapshot != nil {
		if p.incoming == nil || p.incoming.meta.Index != r.Snapshot.Index {
			panic("mismatched incoming snapshot")
		}
		dir := imageDir(r.Snapshot.Index)
		clean(p.disk, dir)
		if err := p.incoming.install(p.fs, dir); err != nil {
			p.busy = nil
			s.ioError(p, err)
			return
		}
	}
	if err := p.log.Save(r); err != nil {
		p.busy = nil
		s.ioError(p, err)
		return
	}
	p.failAt = 0
	p.busy = nil
	if r.HardState != (raft.HardState{}) {
		p.stable = r.HardState
	}
	p.highCommit = p.stable.Commit
	p.stableLast = p.node.Status().LastIndex
	if r.Snapshot != nil {
		prev := p.snapshot.Index
		p.snapshot = *r.Snapshot
		p.lastImage = p.incoming
		s.restore(p, p.incoming)
		p.incoming = nil
		s.report.Restores++
		if prev > 0 {
			clean(p.fs, imageDir(prev))
		}
	}
	s.advance(p, r)
	if p.node == nil {
		return
	}
	s.drive(p)
	for p.node != nil && p.busy == nil && len(p.waiting) > 0 {
		e := p.waiting[0]
		p.waiting[0] = event{}
		p.waiting = p.waiting[1:]
		s.receive(p, e)
	}
}
func (s *system) compact(p *peer) {
	idx := p.machine.applied()
	term, ok := p.node.Term(idx)
	if !ok {
		panic("compact term missing")
	}
	meta := raft.Snapshot{Index: idx, Term: term, Voters: s.ids}
	dir := imageDir(idx)
	clean(p.fs, dir)
	must(p.machine.checkpoint(dir))
	d := p.machine.durable()
	if d < idx {
		violation("SnapshotSafety", "attempt to compact index %d, durable %d", idx, d)
	}
	must(p.log.Compact(meta, d))
	must(p.node.Compact(idx))
	if prev := p.snapshot.Index; prev != 0 {
		clean(p.fs, imageDir(prev))
	}
	p.snapshot = meta
	p.lastImage = capture(p.fs, meta)
	s.report.Checkpoints++
	s.drive(p)
}

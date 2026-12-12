package server

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"strconv"
	"strings"
	"sync"

	"github.com/simon-jd/tidemark/kv"
	"github.com/simon-jd/tidemark/raft"
	"github.com/simon-jd/tidemark/raftlog"
	"github.com/simon-jd/tidemark/vfs"
)

// storage uses immutable image directories and a small LIVE pointer for
// the working LSM. The WAL snapshot selects the recovery image. A crash
// between installing that snapshot and switching LIVE is repaired at Open.
type storage struct {
	c       Config
	log     *raftlog.Log
	db      *kv.Machine
	live    uint64
	bytes   uint64
	mu      sync.Mutex
	current uint64
	pins    map[uint64]int
	retired []uint64
}

func (d *storage) path(name string) string { return filepath.Join(d.c.Data, name) }
func (d *storage) dir(prefix string, id uint64) string {
	return d.path(prefix + "-" + strconv.FormatUint(id, 10))
}
func (d *storage) image(id uint64) string { return d.dir("image", id) }
func (d *storage) state(id uint64) string { return d.dir("state", id) }

func openStorage(c Config) (d *storage, err error) {
	f := c.FS
	if e := f.MkdirAll(c.Data); e != nil {
		return nil, e
	}
	d = &storage{c: c, pins: map[uint64]int{}}
	id := []byte(strconv.FormatUint(c.ID, 10))
	old, e := vfs.ReadFile(f, d.path("MEMBER"))
	if errors.Is(e, fs.ErrNotExist) {
		ls, err := f.List(c.Data)
		if err != nil {
			return nil, err
		}
		for _, n := range ls {
			if n != "MEMBER.tmp" {
				return nil, errors.New("refusing nonempty unrecognized data directory")
			}
		}
		if e = vfs.AtomicWrite(f, d.path("MEMBER"), id); e != nil {
			return nil, e
		}
	} else if e != nil {
		return nil, e
	} else if !bytes.Equal(id, old) {
		return nil, errors.New("data directory belongs to a different member")
	}
	d.log, e = raftlog.Open(f, d.path("raft"))
	if e != nil {
		return nil, e
	}
	defer func(ds *storage) {
		if err != nil {
			ds.close()
		}
	}(d)
	hs, _, snap := d.log.State()
	d.current = snap.Index
	if snap.Index > 0 {
		if _, err := f.Stat(filepath.Join(d.image(snap.Index), "CURRENT")); err != nil {
			return nil, fmt.Errorf("missing snapshot %d: %w", snap.Index, err)
		}
	}
	marker, e := vfs.ReadFile(f, d.path("LIVE"))
	if e == nil {
		d.live, e = strconv.ParseUint(string(marker), 10, 64)
		if e != nil {
			return nil, e
		}
	} else if !errors.Is(e, fs.ErrNotExist) {
		return nil, e
	}
	d.db, e = kv.Open(f, d.state(d.live), c.KV)
	if e != nil {
		return nil, e
	}
	if d.db.Applied() < snap.Index {
		if e = d.restore(snap.Index); e != nil {
			return nil, e
		}
	}
	if d.db.Applied() > hs.Commit {
		return nil, errors.New("durable KV ahead of Raft commit")
	}
	names, e := f.List(c.Data)
	if e != nil {
		return nil, e
	}
	for _, name := range names {
		prefix, suffix, ok := strings.Cut(name, "-")
		if !ok {
			continue
		}
		n, parse := strconv.ParseUint(suffix, 10, 64)
		if parse != nil || suffix != strconv.FormatUint(n, 10) {
			continue
		}
		if prefix == "incoming" || prefix == "image" && n != snap.Index || prefix == "state" && n != d.live {
			if err := removeDir(f, d.path(name)); err != nil {
				return nil, err
			}
		}
	}
	return d, nil
}
func (d *storage) close() error {
	var e error
	if d.db != nil {
		e = d.db.Close()
	}
	return errors.Join(e, d.log.Close())
}
func removeDir(f vfs.FS, path string) error {
	names, e := f.List(path)
	if errors.Is(e, fs.ErrNotExist) {
		return nil
	}
	if e != nil {
		return e
	}
	for _, n := range names {
		if e = f.Remove(filepath.Join(path, n)); e != nil {
			return e
		}
	}
	if e = vfs.SyncDir(f, path); e != nil {
		return e
	}
	if e = f.Remove(path); e != nil {
		return e
	}
	return vfs.SyncDir(f, filepath.Dir(path))
}
func cloneDir(f vfs.FS, src, dst string, writable bool) error {
	if src == dst {
		return fs.ErrInvalid
	}
	files, e := f.List(src)
	if e != nil {
		return e
	}
	if e = removeDir(f, dst); e != nil {
		return e
	}
	if e = f.MkdirAll(dst); e != nil {
		return e
	}
	// Publish CURRENT last. Immutable SST hard links are never opened for
	// overwrite, while the live manifest must not alias a checkpoint.
	for _, name := range files {
		if name == "CURRENT" {
			continue
		}
		from, to := filepath.Join(src, name), filepath.Join(dst, name)
		if !writable || strings.HasSuffix(name, ".sst") {
			e = f.Link(from, to)
		} else {
			var b []byte
			b, e = vfs.ReadFile(f, from)
			if e == nil {
				e = vfs.WriteFile(f, to, b)
			}
		}
		if e != nil {
			return e
		}
	}
	b, e := vfs.ReadFile(f, filepath.Join(src, "CURRENT"))
	if e != nil {
		return e
	}
	return vfs.AtomicWrite(f, filepath.Join(dst, "CURRENT"), b)
}
func (d *storage) restore(index uint64) error {
	if d.live == index {
		return errors.New("selected live tree lacks snapshot marker")
	}
	if e := cloneDir(d.c.FS, d.image(index), d.state(index), true); e != nil {
		return e
	}
	next, e := kv.Open(d.c.FS, d.state(index), d.c.KV)
	if e != nil {
		return e
	}
	if next.Applied() != index {
		next.Close()
		return errors.New("checkpoint and Raft snapshot indexes disagree")
	}
	if e = vfs.AtomicWrite(d.c.FS, d.path("LIVE"), []byte(strconv.FormatUint(index, 10))); e != nil {
		next.Close()
		return e
	}
	old, db := d.live, d.db
	d.live, d.db = index, next
	if e = db.Close(); e != nil {
		return e
	}
	return removeDir(d.c.FS, d.state(old))
}
func (d *storage) selectImage(index uint64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.current != 0 {
		d.retired = append(d.retired, d.current)
	}
	d.current = index
	d.bytes = 0
}
func (d *storage) pin(index uint64) (func(), bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if index == 0 || index != d.current {
		return nil, false
	}
	d.pins[index]++
	return func() {
		d.mu.Lock()
		d.pins[index]--
		if d.pins[index] == 0 {
			delete(d.pins, index)
		}
		d.mu.Unlock()
	}, true
}
func (d *storage) gc() error {
	d.mu.Lock()
	var garbage []uint64
	keep := d.retired[:0]
	for _, i := range d.retired {
		if d.pins[i] != 0 {
			keep = append(keep, i)
		} else {
			garbage = append(garbage, i)
		}
	}
	d.retired = keep
	d.mu.Unlock()
	for _, i := range garbage {
		if err := removeDir(d.c.FS, d.image(i)); err != nil {
			return err
		}
	}
	return nil
}
func (d *storage) compact(n *raft.Node) (raft.Snapshot, error) {
	index := d.db.Applied()
	term, ok := n.Term(index)
	voters, learners := n.Members()
	meta := raft.Snapshot{Index: index, Term: term, Voters: voters, Learners: learners}
	if !ok || index == 0 {
		return meta, raft.ErrCompact
	}
	if index == d.current {
		return meta, nil
	}
	meta, e := n.SnapshotAt(index)
	if e != nil {
		return meta, e
	}
	if e := d.db.Checkpoint(d.image(index)); e != nil {
		return meta, e
	}
	durable, e := d.db.DurableApplied()
	if e != nil {
		return meta, e
	}
	if e = d.log.Compact(meta, durable); e != nil {
		return meta, e
	}
	if e = n.Compact(index); e != nil {
		return meta, e
	}
	d.selectImage(index)
	return meta, d.gc()
}
func (d *storage) save(r raft.Ready, staging string) error {
	if r.Snapshot != nil {
		if staging == "" {
			return errors.New("snapshot without verified files")
		}
		if e := cloneDir(d.c.FS, staging, d.image(r.Snapshot.Index), false); e != nil {
			return e
		}
	}
	if e := d.log.Save(r); e != nil {
		return e
	}
	if r.Snapshot != nil {
		if e := d.restore(r.Snapshot.Index); e != nil {
			return e
		}
		d.selectImage(r.Snapshot.Index)
		return d.gc()
	}
	return nil
}

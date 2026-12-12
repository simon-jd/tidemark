package raftlog

import (
	"errors"
	"fmt"
	"io/fs"
	"slices"

	"github.com/simon-jd/tidemark/raft"
	"github.com/simon-jd/tidemark/vfs"
)

var (
	ErrCorrupt = errors.New("raftlog: corrupted durable state")
	ErrInvalid = errors.New("raftlog: invalid log transition")
)

const SegmentSize = 64 << 20

type Options struct {
	// Set only for tests or deployments needing finer-grained reclamation.
	SegmentSize int64
}

type Log struct {
	fs       vfs.FS
	dir      string
	target   int64
	meta     metadata
	segments []segment
	active   vfs.File
	entries  []raft.Entry
	err      error
	closed   bool
}

func Open(f vfs.FS, dir string) (*Log, error) { return OpenWithOptions(f, dir, Options{}) }
func OpenWithOptions(f vfs.FS, dir string, opt Options) (*Log, error) {
	if opt.SegmentSize == 0 {
		opt.SegmentSize = SegmentSize
	}
	if opt.SegmentSize < 0 || opt.SegmentSize > 1<<30 {
		return nil, ErrInvalid
	}
	l := &Log{fs: f, dir: dir, target: opt.SegmentSize}
	if e := f.MkdirAll(dir); e != nil {
		return nil, e
	}
	if e := l.recover(); e != nil {
		l.Close()
		return nil, e
	}
	return l, nil
}

// State returns a snapshot of the recovered metadata and entries.
// Entry payloads are immutable and may share backing memory with the Log.
func (l *Log) State() (raft.HardState, []raft.Entry, raft.Snapshot) {
	return l.meta.Hard, slices.Clone(l.entries), cloneSnapshot(l.meta.Snapshot)
}
func (l *Log) Close() error {
	if l.closed {
		return nil
	}
	l.closed = true
	return l.closeActive()
}
func (l *Log) closeActive() error {
	if l.active != nil {
		e := l.active.Close()
		l.active = nil
		return e
	}
	return nil
}
func (l *Log) healthy() error {
	if l.err != nil {
		return l.err
	}
	if l.closed {
		return fs.ErrClosed
	}
	return nil
}
func (l *Log) last() uint64 { return l.meta.Snapshot.Index + uint64(len(l.entries)) }
func (l *Log) term(i uint64) uint64 {
	if i == l.meta.Snapshot.Index {
		return l.meta.Snapshot.Term
	}
	return l.entries[i-l.meta.Snapshot.Index-1].Term
}
func (l *Log) validate(rd raft.Ready) error {
	next, old := rd.HardState, l.meta.Hard
	if next.Term < old.Term || next.Commit < old.Commit || next.Term == 0 && next.Vote != 0 || next.Term == old.Term && old.Vote != 0 && next.Vote != old.Vote {
		return fmt.Errorf("%w: hard state %+v to %+v", ErrInvalid, old, next)
	}
	last := l.last()
	prior := l.term(last)
	if s := rd.Snapshot; s != nil {
		if s.Index <= old.Commit || s.Index > next.Commit || s.Term == 0 || s.Term > next.Term {
			return fmt.Errorf("%w: snapshot outside commit boundary", ErrInvalid)
		}
		last, prior = s.Index, s.Term
	}
	if len(rd.Entries) > 0 {
		start := rd.Entries[0].Index
		if start <= old.Commit || start > last+1 || rd.Snapshot != nil && start != last+1 {
			return fmt.Errorf("%w: suffix starts at %d after commit %d", ErrInvalid, start, old.Commit)
		}
		if rd.Snapshot == nil {
			prior = l.term(start - 1)
		}
		last = start - 1
		for _, e := range rd.Entries {
			if e.Index != last+1 || e.Term == 0 || e.Term < prior || e.Term > next.Term || e.Kind > raft.EntryConfig || len(e.Data) > maxPayload {
				return fmt.Errorf("%w: entry index=%d term=%d", ErrInvalid, e.Index, e.Term)
			}
			last, prior = e.Index, e.Term
		}
	}
	if next.Commit > last {
		return fmt.Errorf("%w: commit %d passes last index %d", ErrInvalid, next.Commit, last)
	}
	return nil
}

// Save is the barrier between Ready.Immediate and Ready.Messages. Entries
// overwrite a previous suffix by appending replacement records, so a torn
// replacement never destroys the previously durable committed prefix.
func (l *Log) Save(rd raft.Ready) error {
	if e := l.healthy(); e != nil {
		return e
	}
	if rd.HardState == (raft.HardState{}) {
		rd.HardState = l.meta.Hard
	}
	if e := l.validate(rd); e != nil {
		return e
	}
	if rd.Snapshot != nil {
		l.err = l.install(rd)
	} else {
		l.err = l.save(rd)
	}
	return l.err
}
func (l *Log) save(rd raft.Ready) error {
	h := rd.HardState
	if len(rd.Entries) > 0 {
		// After any crash, even newly persisted uncommitted entries must not
		// carry a term greater than the durable current term. Publish that term
		// first without advancing the durable commit past the old log.
		if h.Term > l.meta.Hard.Term {
			tmp := l.meta
			tmp.Hard = raft.HardState{Term: h.Term, Vote: h.Vote, Commit: l.meta.Hard.Commit}
			if e := l.publish(tmp); e != nil {
				return e
			}
		}
		if e := l.writeEntries(rd.Entries); e != nil {
			return e
		}
		keep := rd.Entries[0].Index - l.meta.Snapshot.Index - 1
		clear(l.entries[keep:])
		l.entries = append(l.entries[:keep], rd.Entries...)
	}
	if h != l.meta.Hard {
		next := l.meta
		next.Hard = h
		return l.publish(next)
	}
	return nil
}

// Compact is safe only after an immutable checkpoint of meta.Index has
// been synced. durableApplied is the engine's persisted index; an in-memory
// applied counter is insufficient while the engine WAL is disabled.
func (l *Log) Compact(meta raft.Snapshot, durableApplied uint64) error {
	if e := l.healthy(); e != nil {
		return e
	}
	i := meta.Index
	if i <= l.meta.Snapshot.Index || i > l.meta.Hard.Commit || i > durableApplied || l.term(i) != meta.Term {
		return raft.ErrCompact
	}
	next := l.meta
	next.Snapshot = cloneSnapshot(meta)
	count := 0
	for count < len(l.segments) && l.segments[count].maxIndex <= i {
		count++
	}
	next.First += uint64(count)
	keep := i - l.meta.Snapshot.Index
	if l.err = l.publish(next); l.err != nil {
		return l.err
	}
	l.entries = slices.Clone(l.entries[keep:])
	old := l.segments[:count]
	l.segments = l.segments[count:]
	if len(l.segments) == 0 {
		if l.err = l.closeActive(); l.err != nil {
			return l.err
		}
	}
	l.err = l.remove(old)
	return l.err
}

// install atomically switches to a fresh WAL generation. The owner must
// already have synced the corresponding application checkpoint directory.
// A crash on either side of publish therefore selects a complete log.
func (l *Log) install(rd raft.Ready) error {
	next := &Log{fs: l.fs, dir: l.dir, target: l.target,
		meta: metadata{Hard: rd.HardState, Snapshot: cloneSnapshot(*rd.Snapshot), Generation: l.meta.Generation + 1, First: 1}}
	if e := next.writeEntries(rd.Entries); e != nil {
		next.Close()
		return e
	}
	if e := l.publish(next.meta); e != nil {
		next.Close()
		return e
	}
	if e := l.closeActive(); e != nil {
		next.Close()
		return e
	}
	old := l.segments
	l.active, l.segments = next.active, next.segments
	l.entries = slices.Clone(rd.Entries)
	return l.remove(old)
}
func (l *Log) remove(old []segment) error {
	if len(old) == 0 {
		return nil
	}
	for _, seg := range old {
		if e := l.fs.Remove(seg.path); e != nil {
			return e
		}
	}
	return vfs.SyncDir(l.fs, l.dir)
}

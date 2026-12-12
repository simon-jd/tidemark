package engine

import (
	"bytes"
	"io/fs"

	"github.com/simon-jd/tidemark/engine/internal/ikey"
	"github.com/simon-jd/tidemark/engine/manifest"
)

// Get returns a copy. A present empty value is distinguished by ok=true.
func (d *DB) Get(k []byte) ([]byte, bool, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.getLocked(k, d.seq, false)
}

// GetDurable returns the value in the published SST version, ignoring WAL
// and memtables. Use the durable applied marker before truncating a Raft log.
func (d *DB) GetDurable(k []byte) ([]byte, bool, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.getLocked(k, d.version.Durable, true)
}

func value(k, v []byte, err error) ([]byte, bool, error) {
	if err != nil || k == nil || ikey.Kind(k) == ikey.Delete {
		return nil, false, err
	}
	return bytes.Clone(v), true, nil
}

func (d *DB) getLocked(user []byte, seq uint64, durable bool) ([]byte, bool, error) {
	if err := d.errLocked(); err != nil {
		return nil, false, err
	}
	target := ikey.Seek(user, seq)
	if !durable {
		if k, v := d.mem.Lookup(target); k != nil {
			return value(k, v, nil)
		}
		for i := len(d.pending) - 1; i >= 0; i-- {
			if k, v := d.pending[i].mem.Lookup(target); k != nil {
				return value(k, v, nil)
			}
		}
	}
	// Sources are considered newest first. A tombstone is a definitive hit.
	for _, f := range d.version.Levels[0] {
		if f.Contains(user) {
			k, v, err := d.readers[f.ID].Lookup(target)
			if err != nil || k != nil {
				return value(k, v, err)
			}
		}
	}
	for level := 1; level < manifest.Levels; level++ {
		if f, ok := d.version.Find(level, user); ok {
			k, v, err := d.readers[f.ID].Lookup(target)
			if err != nil || k != nil {
				return value(k, v, err)
			}
		}
	}
	return nil, false, nil
}

// Snapshot pins an engine sequence, not a Raft index. Close it when done
// so that the next compaction may reclaim the older versions.
type Snapshot struct {
	db     *DB
	seq    uint64
	closed bool
}

func (d *DB) Snapshot() *Snapshot {
	d.mu.Lock()
	defer d.mu.Unlock()
	s := &Snapshot{db: d, seq: d.seq}
	d.snapshots[s] = s.seq
	return s
}
func (s *Snapshot) Close() error {
	s.db.mu.Lock()
	defer s.db.mu.Unlock()
	delete(s.db.snapshots, s)
	s.closed = true
	return nil
}
func (s *Snapshot) Get(k []byte) ([]byte, bool, error) {
	s.db.mu.RLock()
	defer s.db.mu.RUnlock()
	if s.closed {
		return nil, false, fs.ErrClosed
	}
	return s.db.getLocked(k, s.seq, false)
}
func (s *Snapshot) Sequence() uint64 { return s.seq }
func (d *DB) DurableSequence() uint64 {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.version.Durable
}

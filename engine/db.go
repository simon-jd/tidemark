// Package engine implements a single-directory log-structured key-value store.
// A directory may be opened by one DB at a time.
package engine

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"sort"
	"strings"
	"sync"

	"github.com/simon-jd/tidemark/engine/cache"
	"github.com/simon-jd/tidemark/engine/internal/ikey"
	"github.com/simon-jd/tidemark/engine/manifest"
	"github.com/simon-jd/tidemark/engine/memtable"
	"github.com/simon-jd/tidemark/engine/sstable"
	"github.com/simon-jd/tidemark/engine/wal"
	"github.com/simon-jd/tidemark/vfs"
)

// Batch owns its input bytes and preserves insertion order. A batch is
// published as a unit, even if it updates the same user key more than once.
type Batch struct{ ops []wal.Op }

func (b *Batch) Set(k, v []byte) {
	b.ops = append(b.ops, wal.Op{Kind: ikey.Set, Key: bytes.Clone(k), Value: bytes.Clone(v)})
}
func (b *Batch) Delete(k []byte) {
	b.ops = append(b.ops, wal.Op{Kind: ikey.Delete, Key: bytes.Clone(k)})
}
func (b *Batch) Len() int { return len(b.ops) }
func (b *Batch) Reset()   { clear(b.ops); b.ops = b.ops[:0] }

type DB struct {
	// Lock order: writer, work, mu. Data block reads take only mu.RLock.
	writer, work sync.Mutex
	cache        *cache.LRU
	manifest     *manifest.Log
	version      manifest.Version
	readers      map[uint64]*sstable.Reader
	lastID       uint64
	pending      []*immutable
	scheduled    bool
	snapshots    map[*Snapshot]uint64
	counts       counters
	fs           vfs.FS
	dir          string
	opts         Options
	mu           sync.RWMutex
	fatal        error
	closed       bool
	mem          *memtable.Table
	seq          uint64
	log          vfs.File
	logs         []string
}

// Open recovers durable batches in order. A torn final record is trimmed
// before the next append, even if the recovered database is empty.
func Open(f vfs.FS, dir string, opts Options) (*DB, error) {
	if err := f.MkdirAll(dir); err != nil {
		return nil, err
	}
	opts.defaults()
	d := &DB{dir: filepath.Clean(dir), opts: opts, mem: memtable.New(), cache: cache.New(opts.CacheBytes),
		readers: make(map[uint64]*sstable.Reader), snapshots: make(map[*Snapshot]uint64)}
	d.fs = measuredFS{FS: f, c: &d.counts}
	if err := d.recoverTables(); err != nil {
		d.Close()
		return nil, err
	}
	if err := d.recoverWAL(); err != nil {
		d.Close()
		return nil, err
	}
	if d.mem.Bytes() >= opts.MemtableBytes {
		if err := d.sealLocked(); err != nil {
			d.Close()
			return nil, err
		}
	}
	if d.moreLocked() {
		d.scheduled = true
		opts.Scheduler.Schedule(d.runJob)
	}
	return d, nil
}

func (d *DB) recoverWAL() error {
	names, err := d.fs.List(d.dir)
	if err != nil {
		return err
	}
	for _, name := range names {
		if strings.HasSuffix(name, ".wal") && strings.HasPrefix(name, "wal-") {
			d.logs = append(d.logs, filepath.Join(d.dir, name))
		}
	}
	sort.Strings(d.logs)
	for i, name := range d.logs {
		fd, err := d.fs.Open(name)
		if err != nil {
			return err
		}
		err = wal.Replay(fd, i == len(d.logs)-1, func(first uint64, ops []wal.Op) error {
			if first+uint64(len(ops))-1 <= d.version.Durable {
				return nil
			}
			if first != d.seq+1 {
				return fmt.Errorf("WAL sequence gap: expected %d, got %d", d.seq+1, first)
			}
			if d.opts.DisableWAL {
				return errors.New("cannot disable WAL with unflushed records")
			}
			d.install(ops)
			return nil
		})
		cerr := fd.Close()
		if err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
		if cerr != nil {
			return cerr
		}
	}
	return nil
}

func (d *DB) ensureWAL() error {
	if d.log != nil {
		return nil
	}
	if len(d.logs) == 0 {
		name := filepath.Join(d.dir, fmt.Sprintf("wal-%020d.wal", d.seq+1))
		f, err := d.fs.Create(name)
		if err != nil {
			return err
		}
		d.log = f
		d.logs = append(d.logs, name)
		return vfs.SyncDir(d.fs, d.dir)
	}
	var err error
	d.log, err = d.fs.Open(d.logs[len(d.logs)-1])
	return err
}

func (d *DB) install(ops []wal.Op) {
	for _, op := range ops {
		d.seq++
		d.mem.Add(ikey.Encode(op.Key, d.seq, op.Kind), op.Value)
	}
}

// Apply returns after WAL sync unless DisableWAL was requested. An I/O
// failure stops this DB instance. The result of a failed sync is uncertain.
func (d *DB) Apply(b *Batch) error {
	d.writer.Lock()
	defer d.writer.Unlock()
	d.mu.Lock()
	if err := d.writeLocked(b); err != nil {
		d.mu.Unlock()
		return err
	}
	schedule := len(d.pending) > 0 && !d.scheduled
	if schedule {
		d.scheduled = true
	}
	slow := len(d.pending) >= 4
	d.mu.Unlock()
	if schedule {
		d.opts.Scheduler.Schedule(d.runJob)
	}
	if slow {
		return d.assist()
	}
	if schedule {
		return d.Err()
	}
	return nil
}

func (d *DB) writeLocked(b *Batch) error {
	if err := d.errLocked(); err != nil {
		return err
	}
	if b.Len() == 0 {
		return nil
	}
	if uint64(b.Len()) > ikey.MaxSeq-d.seq {
		return errors.New("engine sequence exhausted")
	}
	if !d.opts.DisableWAL {
		if err := d.ensureWAL(); err != nil {
			d.fatal = err
			return err
		}
		if err := wal.Write(d.log, d.seq+1, b.ops); err != nil {
			if !errors.Is(err, wal.ErrTooLarge) {
				d.fatal = err
			}
			return err
		}
	}
	d.install(b.ops)
	if d.mem.Bytes() >= d.opts.MemtableBytes {
		if err := d.sealLocked(); err != nil {
			d.fatal = err
			return err
		}
	}
	return nil
}

func (d *DB) Sequence() uint64 { d.mu.RLock(); defer d.mu.RUnlock(); return d.seq }

func (d *DB) errLocked() error {
	if d.fatal != nil {
		return d.fatal
	}
	if d.closed {
		return fs.ErrClosed
	}
	return nil
}
func (d *DB) Err() error { d.mu.RLock(); defer d.mu.RUnlock(); return d.errLocked() }

// Close releases open files without forcing an extra flush.
func (d *DB) Close() error {
	d.writer.Lock()
	defer d.writer.Unlock()
	d.work.Lock()
	defer d.work.Unlock()
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return nil
	}
	d.closed = true
	err := d.fatal
	if d.log != nil {
		err = errors.Join(err, d.log.Close())
	}
	if d.manifest != nil {
		err = errors.Join(err, d.manifest.Close())
	}
	for _, r := range d.readers {
		err = errors.Join(err, r.Close())
	}
	return err
}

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

	"github.com/simon-jd/tidemark/engine/internal/ikey"
	"github.com/simon-jd/tidemark/engine/memtable"
	"github.com/simon-jd/tidemark/engine/wal"
	"github.com/simon-jd/tidemark/vfs"
)

type Options struct {
	// DisableWAL delegates crash recovery of unflushed batches to the caller.
	DisableWAL bool
}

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
	fs     vfs.FS
	dir    string
	opts   Options
	mu     sync.RWMutex
	fatal  error
	closed bool
	mem    *memtable.Table
	seq    uint64
	log    vfs.File
	logs   []string
}

// Open recovers durable batches in order. A torn final record is trimmed
// before the next append, even if the recovered database is empty.
func Open(f vfs.FS, dir string, opts Options) (*DB, error) {
	if err := f.MkdirAll(dir); err != nil {
		return nil, err
	}
	d := &DB{fs: f, dir: filepath.Clean(dir), opts: opts, mem: memtable.New()}
	if err := d.recoverWAL(); err != nil {
		return nil, err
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
			if first+uint64(len(ops))-1 <= d.seq {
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
	d.mu.Lock()
	defer d.mu.Unlock()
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
	return nil
}

// Get returns a copy. A present empty value is distinguished by ok=true.
func (d *DB) Get(k []byte) ([]byte, bool, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	if err := d.errLocked(); err != nil {
		return nil, false, err
	}
	key, v := d.mem.Lookup(ikey.Seek(k, d.seq))
	if key == nil || ikey.Kind(key) == ikey.Delete {
		return nil, false, nil
	}
	return bytes.Clone(v), true, nil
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
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return nil
	}
	d.closed = true
	if d.log != nil {
		return errors.Join(d.fatal, d.log.Close())
	}
	return d.fatal
}

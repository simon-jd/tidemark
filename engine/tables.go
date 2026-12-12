package engine

import (
	"bytes"
	"errors"
	"path/filepath"

	"github.com/simon-jd/tidemark/engine/internal/ikey"
	"github.com/simon-jd/tidemark/engine/manifest"
	"github.com/simon-jd/tidemark/engine/sstable"
	"github.com/simon-jd/tidemark/vfs"
)

// tableOutput bounds temporary space during compaction. Only one output
// block writer is active, and versions of a user key stay in the same SST.
type tableOutput struct {
	d      *DB
	level  int
	fd     vfs.File
	w      *sstable.Writer
	meta   manifest.File
	tables []manifest.File
}

func (o *tableOutput) emit(key, value []byte) error {
	user := ikey.User(key)
	if o.w != nil && o.w.Size() >= o.d.opts.TargetFileBytes && !bytes.Equal(o.meta.Last, user) {
		if err := o.finish(); err != nil {
			return err
		}
	}
	if o.w == nil {
		o.d.lastID++
		o.meta = manifest.File{ID: o.d.lastID, Level: o.level, First: bytes.Clone(user)}
		fd, err := o.d.fs.Create(filepath.Join(o.d.dir, o.meta.Name()))
		if err != nil {
			return err
		}
		o.fd, o.w = fd, sstable.NewWriter(fd)
	}
	o.meta.Last = append(o.meta.Last[:0], user...)
	return o.w.Add(key, value)
}
func (o *tableOutput) finish() error {
	if o.w == nil {
		return nil
	}
	err := o.w.Finish()
	o.meta.Size = o.w.Size()
	err = errors.Join(err, o.fd.Close())
	o.fd, o.w = nil, nil
	if err == nil {
		o.tables = append(o.tables, o.meta)
	}
	return err
}
func (o *tableOutput) close() {
	if o.fd != nil {
		o.fd.Close()
	}
}

// publish never retires a WAL or source table before the new table names
// and the manifest edit are durable. All maintenance callers hold work.
func (d *DB) publish(edit manifest.Edit, frozen *immutable) error {
	next, err := d.version.With(edit)
	if err != nil {
		return err
	}
	if len(edit.Add) != 0 {
		if err = vfs.SyncDir(d.fs, d.dir); err != nil {
			return err
		}
	}
	added := make(map[uint64]*sstable.Reader, len(edit.Add))
	defer func() {
		for _, r := range added {
			r.Close()
		}
	}()
	for _, f := range edit.Add {
		r, e := d.openTable(f)
		if e != nil {
			return e
		}
		added[f.ID] = r
	}
	if err = d.manifest.Append(edit, next); err != nil {
		return err
	}

	// Exclusive access waits for scans of the previous version to finish.
	d.mu.Lock()
	var retired []*sstable.Reader
	for _, id := range edit.Remove {
		retired = append(retired, d.readers[id])
		delete(d.readers, id)
	}
	for id, r := range added {
		d.readers[id] = r
	}
	added = nil
	d.version = next
	if frozen != nil {
		d.pending[0] = nil
		d.pending = d.pending[1:]
		d.counts.flushes++
	} else {
		d.counts.compactions++
	}
	d.mu.Unlock()

	var cleanup error
	for i, id := range edit.Remove {
		cleanup = errors.Join(cleanup, retired[i].Close())
		path := filepath.Join(d.dir, manifest.File{ID: id}.Name())
		cleanup = errors.Join(cleanup, d.fs.Remove(path))
	}
	if frozen != nil {
		for _, p := range frozen.logs {
			cleanup = errors.Join(cleanup, d.fs.Remove(p))
		}
	}
	if cleanup != nil {
		return cleanup
	}
	if len(edit.Remove) > 0 || frozen != nil && len(frozen.logs) > 0 {
		return vfs.SyncDir(d.fs, d.dir)
	}
	return nil
}

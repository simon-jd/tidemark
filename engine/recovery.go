package engine

import (
	"fmt"
	"path/filepath"
	"strings"

	"github.com/simon-jd/tidemark/engine/manifest"
	"github.com/simon-jd/tidemark/engine/sstable"
	"github.com/simon-jd/tidemark/vfs"
)

func (d *DB) openTable(f manifest.File) (*sstable.Reader, error) {
	p := filepath.Join(d.dir, f.Name())
	fd, err := d.fs.Open(p)
	if err != nil {
		return nil, err
	}
	size, err := fd.Size()
	if err == nil && size != f.Size {
		err = fmt.Errorf("expected %d bytes, got %d", f.Size, size)
	}
	var r *sstable.Reader
	if err == nil {
		r, err = sstable.Open(fd, sstable.ReaderOptions{FileID: f.ID, Cache: d.cache, Metrics: &d.counts.reads})
	}
	if err != nil {
		fd.Close()
		return nil, fmt.Errorf("open %s: %w", p, err)
	}
	return r, nil
}

func (d *DB) recoverTables() error {
	var err error
	d.manifest, d.version, err = manifest.Open(d.fs, d.dir, d.opts.ManifestEdits)
	if err != nil {
		return err
	}
	d.seq = d.version.Durable
	live := make(map[string]bool)
	for _, files := range d.version.Levels {
		for _, f := range files {
			r, e := d.openTable(f)
			if e != nil {
				return e
			}
			d.readers[f.ID] = r
			d.lastID = max(d.lastID, f.ID)
			live[f.Name()] = true
		}
	}
	// A crash can leave new, unpublished SSTs or already retired files. Only
	// delete garbage after every live table has been opened successfully.
	names, err := d.fs.List(d.dir)
	if err != nil {
		return err
	}
	changed := false
	for _, p := range names {
		obsolete := strings.HasSuffix(p, ".sst") && !live[p] || strings.HasPrefix(p, "MANIFEST-") && p != d.manifest.Name() || p == "CURRENT.tmp"
		if obsolete {
			if err = d.fs.Remove(filepath.Join(d.dir, p)); err != nil {
				return err
			}
			changed = true
		}
	}
	if changed {
		return vfs.SyncDir(d.fs, d.dir)
	}
	return nil
}

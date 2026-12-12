package engine

import (
	"fmt"
	"io/fs"
	"path/filepath"
)

// Checkpoint seals and flushes the current batch sequence, hard-links its
// immutable SSTs and copies (never links) the writable manifest. Destination
// must be new or empty and on the same filesystem. CURRENT is published last.
// If a copy fails, discard the incomplete destination before retrying.
func (d *DB) Checkpoint(dst string) error {
	d.writer.Lock()
	defer d.writer.Unlock()
	d.work.Lock()
	defer d.work.Unlock()
	if err := d.Err(); err != nil {
		return err
	}
	dst = filepath.Clean(dst)
	if err := d.fs.MkdirAll(dst); err != nil {
		return err
	}
	names, err := d.fs.List(dst)
	if err != nil {
		return err
	}
	if len(names) != 0 {
		return fmt.Errorf("checkpoint %s: %w", dst, fs.ErrExist)
	}
	if err = d.flushLocked(); err != nil {
		return err
	}
	for _, files := range d.version.Levels {
		for _, f := range files {
			if err = d.fs.Link(filepath.Join(d.dir, f.Name()), filepath.Join(dst, f.Name())); err != nil {
				return err
			}
		}
	}
	return d.manifest.Copy(dst)
}

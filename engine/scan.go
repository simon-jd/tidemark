package engine

import (
	"bytes"
	"io/fs"
	"sort"

	"github.com/simon-jd/tidemark/engine/internal/ikey"
	"github.com/simon-jd/tidemark/engine/iterator"
	"github.com/simon-jd/tidemark/engine/manifest"
)

// Scan visits [lower,upper) in byte order. A nil upper has no limit. Return
// false to stop. The callback owns both slices and runs under a read lock,
// so it must not call back into this DB.
func (d *DB) Scan(lower, upper []byte, visit func(k, v []byte) bool) error {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.scanLocked(lower, upper, d.seq, visit)
}

// Scan uses the same bound and callback rules as DB.Scan.
func (s *Snapshot) Scan(lower, upper []byte, visit func(k, v []byte) bool) error {
	s.db.mu.RLock()
	defer s.db.mu.RUnlock()
	if s.closed {
		return fs.ErrClosed
	}
	return s.db.scanLocked(lower, upper, s.seq, visit)
}

func (d *DB) scanLocked(lower, upper []byte, seq uint64, visit func(k, v []byte) bool) error {
	if err := d.errLocked(); err != nil {
		return err
	}
	if upper != nil && bytes.Compare(lower, upper) >= 0 {
		return nil
	}
	var target []byte
	if lower != nil {
		target = ikey.Seek(lower, seq)
	}
	inputs := []iterator.Source{d.mem.Seek(target)}
	for _, f := range d.pending {
		inputs = append(inputs, f.mem.Seek(target))
	}
	for _, f := range d.version.Levels[0] {
		if bytes.Compare(f.Last, lower) >= 0 && (upper == nil || bytes.Compare(f.First, upper) < 0) {
			inputs = append(inputs, d.readers[f.ID].Seek(target))
		}
	}
	for level := 1; level < manifest.Levels; level++ {
		files := d.version.Levels[level]
		start := sort.Search(len(files), func(i int) bool { return bytes.Compare(files[i].Last, lower) >= 0 })
		end := len(files)
		if upper != nil {
			end = sort.Search(end, func(i int) bool { return bytes.Compare(files[i].First, upper) >= 0 })
		}
		if start >= end {
			continue
		}
		stream := iterator.Concatenate(end-start, func(i int) iterator.Source {
			r := d.readers[files[start+i].ID]
			if i == 0 {
				return r.Seek(target)
			}
			return r.Seek(nil)
		})
		inputs = append(inputs, stream)
	}
	return iterator.Visible(iterator.Merge(inputs...), seq, upper, visit)
}

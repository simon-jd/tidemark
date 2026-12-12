// Package manifest tracks the live SST set and the last fully flushed batch.
package manifest

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"slices"
	"sort"

	"github.com/simon-jd/tidemark/engine/internal/ikey"
)

const Levels = 7

type File struct {
	ID          uint64
	Level       int
	First, Last []byte // inclusive user-key bounds
	Size        int64
}

func (f File) Name() string { return fmt.Sprintf("%020d.sst", f.ID) }
func (f File) Contains(k []byte) bool {
	return bytes.Compare(f.First, k) <= 0 && bytes.Compare(k, f.Last) <= 0
}

type Edit struct {
	Durable uint64
	Add     []File
	Remove  []uint64
}
type Version struct {
	Durable uint64
	Levels  [Levels][]File // L0 newest first, other levels by lower bound
}

func (v Version) Snapshot() Edit {
	e := Edit{Durable: v.Durable}
	for _, files := range v.Levels {
		e.Add = append(e.Add, files...)
	}
	return e
}

// With constructs a new version without touching the old one. A higher
// level is sorted and disjoint in user-key space, even for snapshot versions.
func (v Version) With(e Edit) (Version, error) {
	if e.Durable < v.Durable || e.Durable > ikey.MaxSeq {
		return Version{}, errors.New("invalid manifest sequence")
	}
	n := Version{Durable: e.Durable}
	removed := make(map[uint64]bool, len(e.Remove))
	for _, id := range e.Remove {
		if removed[id] {
			return Version{}, fmt.Errorf("repeated removal of table %d", id)
		}
		removed[id] = true
	}
	seen := make(map[uint64]bool)
	for level, files := range v.Levels {
		for _, f := range files {
			seen[f.ID] = true
			if removed[f.ID] {
				delete(removed, f.ID)
				continue
			}
			n.Levels[level] = append(n.Levels[level], f)
		}
	}
	if len(removed) > 0 {
		return Version{}, errors.New("manifest removes missing table")
	}
	for _, f := range e.Add {
		if f.ID == 0 || seen[f.ID] || f.Level < 0 || f.Level >= Levels || f.Size <= 0 || bytes.Compare(f.First, f.Last) > 0 {
			return Version{}, fmt.Errorf("invalid manifest table %d", f.ID)
		}
		seen[f.ID] = true
		n.Levels[f.Level] = append(n.Levels[f.Level], f)
	}
	slices.SortFunc(n.Levels[0], func(a, b File) int { return cmp.Compare(b.ID, a.ID) })
	for level := 1; level < Levels; level++ {
		files := n.Levels[level]
		slices.SortFunc(files, func(a, b File) int { return bytes.Compare(a.First, b.First) })
		for i := 1; i < len(files); i++ {
			if bytes.Compare(files[i-1].Last, files[i].First) >= 0 {
				return Version{}, fmt.Errorf("level %d overlaps: %d and %d", level, files[i-1].ID, files[i].ID)
			}
		}
	}
	return n, nil
}

// Intersect returns the contiguous span overlapping [lo,hi] in L1 or below.
func (v *Version) Intersect(level int, lo, hi []byte) []File {
	files := v.Levels[level]
	first := sort.Search(len(files), func(i int) bool { return bytes.Compare(files[i].Last, lo) >= 0 })
	end := sort.Search(len(files), func(i int) bool { return bytes.Compare(files[i].First, hi) > 0 })
	return files[first:end]
}
func (v *Version) Find(level int, key []byte) (File, bool) {
	files := v.Levels[level]
	i := sort.Search(len(files), func(i int) bool { return bytes.Compare(files[i].Last, key) >= 0 })
	if i < len(files) && bytes.Compare(files[i].First, key) <= 0 {
		return files[i], true
	}
	return File{}, false
}

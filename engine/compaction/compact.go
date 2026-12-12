package compaction

import (
	"bytes"

	"github.com/simon-jd/tidemark/engine/internal/ikey"
	"github.com/simon-jd/tidemark/engine/iterator"
	"github.com/simon-jd/tidemark/engine/manifest"
)

// Stream retains every version newer than the oldest live snapshot, plus
// the first version at or before it. A base tombstone can be elided only
// when no deeper file can expose an older value. The picker has already
// included all potentially overlapping tables in the output level.
func Stream(src iterator.Source, v manifest.Version, out int, oldest uint64, emit func(key, value []byte) error) error {
	var prev []byte
	covered := false
	for ; src.Valid(); src.Next() {
		k := src.Key()
		user := ikey.User(k)
		if !bytes.Equal(prev, user) {
			prev = append(prev[:0], user...)
			covered = false
		}
		if covered {
			continue
		}
		if ikey.Seq(k) <= oldest {
			covered = true
			if ikey.Kind(k) == ikey.Delete && !mayHaveOlder(&v, out, user) {
				continue
			}
		}
		if err := emit(k, src.Value()); err != nil {
			return err
		}
	}
	return src.Err()
}
func mayHaveOlder(v *manifest.Version, out int, user []byte) bool {
	for level := out + 1; level < manifest.Levels; level++ {
		if _, ok := v.Find(level, user); ok {
			return true
		}
	}
	return false
}

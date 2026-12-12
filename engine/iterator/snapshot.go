package iterator

import (
	"bytes"

	"github.com/simon-jd/tidemark/engine/internal/ikey"
)

// Visible selects the first version visible at seq for each user key.
// Delete markers hide every older version of the same key in any source.
func Visible(src Source, seq uint64, upper []byte, visit func(k, v []byte) bool) error {
	var prev []byte
	havePrev := false
	for ; src.Valid(); src.Next() {
		k := src.Key()
		user := ikey.User(k)
		if upper != nil && bytes.Compare(user, upper) >= 0 {
			return nil
		}
		if ikey.Seq(k) > seq || havePrev && bytes.Equal(prev, user) {
			continue
		}
		prev = append(prev[:0], user...)
		havePrev = true
		if ikey.Kind(k) == ikey.Set && !visit(bytes.Clone(user), bytes.Clone(src.Value())) {
			return nil
		}
	}
	return src.Err()
}

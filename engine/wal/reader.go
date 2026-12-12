package wal

import (
	"encoding/binary"
	"fmt"

	"github.com/simon-jd/tidemark/engine/internal/ikey"
	"github.com/simon-jd/tidemark/engine/internal/record"
	"github.com/simon-jd/tidemark/vfs"
)

func Replay(fd vfs.File, tail bool, apply func(first uint64, ops []Op) error) error {
	return record.Replay(fd, tail, func(p []byte) error {
		if len(p) < 12 {
			return record.ErrCorrupt
		}
		first := binary.LittleEndian.Uint64(p)
		count := binary.LittleEndian.Uint32(p[8:])
		p = p[12:]
		if count == 0 || int(count) > len(p)/9 || first == 0 || first > ikey.MaxSeq || uint64(count)-1 > ikey.MaxSeq-first {
			return fmt.Errorf("%w: invalid WAL range", record.ErrCorrupt)
		}
		ops := make([]Op, count)
		for i := range ops {
			if len(p) < 9 || p[0] > ikey.Set {
				return record.ErrCorrupt
			}
			kind := p[0]
			k := int(binary.LittleEndian.Uint32(p[1:]))
			v := int(binary.LittleEndian.Uint32(p[5:]))
			p = p[9:]
			if k > len(p) || v > len(p)-k || (kind == ikey.Delete && v != 0) {
				return record.ErrCorrupt
			}
			ops[i] = Op{kind, p[:k:k], p[k : k+v : k+v]}
			p = p[k+v:]
		}
		if len(p) != 0 {
			return record.ErrCorrupt
		}
		return apply(first, ops)
	})
}

// Package wal encodes an entire batch into a single checksummed record.
package wal

import (
	"encoding/binary"
	"errors"

	"github.com/simon-jd/tidemark/engine/internal/ikey"
	"github.com/simon-jd/tidemark/engine/internal/record"
	"github.com/simon-jd/tidemark/vfs"
)

type Op struct {
	Kind       byte
	Key, Value []byte
}

var ErrTooLarge = errors.New("batch exceeds WAL size limit")

// Write syncs before returning. Each record stores the first assigned sequence
// and the count, followed by kind, key length, value length, key and value.
func Write(fd vfs.File, first uint64, ops []Op) error {
	size := 12
	for _, op := range ops {
		size += 9 + len(op.Key) + len(op.Value)
		if size > record.MaxSize {
			return ErrTooLarge
		}
	}
	if len(ops) == 0 || first == 0 || first > ikey.MaxSeq || uint64(len(ops))-1 > ikey.MaxSeq-first {
		return errors.New("invalid WAL sequence range")
	}
	b := record.Buffer(size)
	b = binary.LittleEndian.AppendUint64(b, first)
	b = binary.LittleEndian.AppendUint32(b, uint32(len(ops)))
	for _, op := range ops {
		b = append(b, op.Kind)
		b = binary.LittleEndian.AppendUint32(b, uint32(len(op.Key)))
		b = binary.LittleEndian.AppendUint32(b, uint32(len(op.Value)))
		b = append(b, op.Key...)
		b = append(b, op.Value...)
	}
	return record.Sync(fd, b)
}

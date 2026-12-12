// Package record frames the append-only WAL and manifest. A redundant length
// distinguishes an interrupted append from a corrupted length field.
package record

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"

	"github.com/simon-jd/tidemark/vfs"
)

const (
	Header  = 12
	MaxSize = 512 << 20
)

var table = crc32.MakeTable(crc32.Castagnoli)
var ErrCorrupt = errors.New("corrupt record")

// Buffer creates space for one header followed by the caller's payload.
func Buffer(size int) []byte { return make([]byte, Header, Header+size) }

// Sync consumes a framed buffer with Header bytes reserved at the start.
func Sync(fd vfs.File, frame []byte) error {
	n := len(frame) - Header
	if n <= 0 || n > MaxSize {
		return fmt.Errorf("record size %d outside allowed range", n)
	}
	binary.LittleEndian.PutUint32(frame, uint32(n))
	binary.LittleEndian.PutUint32(frame[4:], ^uint32(n))
	binary.LittleEndian.PutUint32(frame[8:], crc32.Checksum(frame[Header:], table))
	nw, err := fd.Write(frame)
	if err != nil {
		return err
	}
	if nw != len(frame) {
		return io.ErrShortWrite
	}
	return fd.Sync()
}

// Replay accepts an incomplete final frame only in the writable tail and
// trims it before new records can be appended. A complete bad CRC is fatal.
func Replay(fd vfs.File, tail bool, visit func([]byte) error) error {
	size, err := fd.Size()
	if err != nil {
		return err
	}
	var off int64
	var h [Header]byte
	for off+Header <= size {
		if _, err = fd.ReadAt(h[:], off); err != nil {
			return err
		}
		n := binary.LittleEndian.Uint32(h[:])
		if n == 0 || n > MaxSize || binary.LittleEndian.Uint32(h[4:]) != ^n {
			return fmt.Errorf("%w at offset %d: size", ErrCorrupt, off)
		}
		if int64(n) > size-off-Header {
			break
		}
		payload := make([]byte, n)
		if _, err = fd.ReadAt(payload, off+Header); err != nil {
			return err
		}
		if crc32.Checksum(payload, table) != binary.LittleEndian.Uint32(h[8:]) {
			return fmt.Errorf("%w at offset %d: checksum", ErrCorrupt, off)
		}
		if err = visit(payload); err != nil {
			return err
		}
		off += Header + int64(n)
	}
	if off == size {
		return nil
	}
	if !tail {
		return fmt.Errorf("%w at offset %d: torn non-final file", ErrCorrupt, off)
	}
	if err = fd.Truncate(off); err != nil {
		return err
	}
	return fd.Sync()
}

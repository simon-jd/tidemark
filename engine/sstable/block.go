package sstable

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"sort"

	"github.com/simon-jd/tidemark/engine/internal/ikey"
)

const (
	blockSize       = 4096
	restartInterval = 16
	checksumSize    = 4
	maxBlock        = 512 << 20
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)
var ErrCorrupt = errors.New("corrupt SSTable")

// Records encode shared length, unshared length and value length as uvarints.
// Every 16th record begins with a full key and its offset appears in the
// suffix, which ends in the number of restart offsets.
type blockBuilder struct {
	data     []byte
	restarts []uint32
	count    int
}

func (b *blockBuilder) size() int { return len(b.data) + 4*(len(b.restarts)+1) + checksumSize }
func (b *blockBuilder) add(last, key, value []byte) {
	shared := 0
	if b.count%restartInterval == 0 {
		b.restarts = append(b.restarts, uint32(len(b.data)))
	} else {
		for shared < min(len(last), len(key)) && last[shared] == key[shared] {
			shared++
		}
	}
	b.data = binary.AppendUvarint(b.data, uint64(shared))
	b.data = binary.AppendUvarint(b.data, uint64(len(key)-shared))
	b.data = binary.AppendUvarint(b.data, uint64(len(value)))
	b.data = append(b.data, key[shared:]...)
	b.data = append(b.data, value...)
	b.count++
}
func (b *blockBuilder) finish() []byte {
	p := b.data
	for _, off := range b.restarts {
		p = binary.LittleEndian.AppendUint32(p, off)
	}
	p = binary.LittleEndian.AppendUint32(p, uint32(len(b.restarts)))
	b.data = p[:0]
	b.restarts = b.restarts[:0]
	b.count = 0
	return p
}

type blockCursor struct {
	records, restarts []byte
	key, value        []byte
	off               int
	err               error
}

func (c *blockCursor) open(p, target []byte) {
	c.err = nil
	c.key = c.key[:0]
	c.value = nil
	if len(p) < 8 {
		c.err = ErrCorrupt
		return
	}
	n := int(binary.LittleEndian.Uint32(p[len(p)-4:]))
	if n == 0 || n > (len(p)-4)/4 {
		c.err = ErrCorrupt
		return
	}
	end := len(p) - 4 - 4*n
	c.records, c.restarts = p[:end], p[end:len(p)-4]
	if end == 0 || c.restart(0) != 0 {
		c.err = ErrCorrupt
		return
	}
	c.off = 0
	if target != nil && n > 1 {
		// Start at the last restart <= target. Search reads only full keys.
		i := sort.Search(n, func(i int) bool {
			if c.err != nil {
				return true
			}
			pos := c.restart(i)
			shared, suffix, _, _, ok := decodeRecord(c.records, pos)
			if !ok || shared != 0 || !ikey.Valid(suffix) {
				c.err = ErrCorrupt
				return true
			}
			return ikey.Compare(suffix, target) > 0
		})
		if c.err != nil {
			return
		}
		if i > 0 {
			c.off = c.restart(i - 1)
		}
	}
	for {
		if !c.advance() {
			if c.err == nil {
				c.err = ErrCorrupt
			}
			return
		}
		if target == nil || ikey.Compare(c.key, target) >= 0 {
			return
		}
	}
}
func (c *blockCursor) restart(i int) int { return int(binary.LittleEndian.Uint32(c.restarts[4*i:])) }

func decodeRecord(p []byte, off int) (shared int, suffix, value []byte, next int, ok bool) {
	if off < 0 || off >= len(p) {
		return
	}
	a, m := binary.Uvarint(p[off:])
	if m <= 0 || a > maxBlock {
		return
	}
	off += m
	b, m := binary.Uvarint(p[off:])
	if m <= 0 {
		return
	}
	off += m
	v, m := binary.Uvarint(p[off:])
	if m <= 0 {
		return
	}
	off += m
	if b > uint64(len(p)-off) || v > uint64(len(p)-off)-b {
		return
	}
	mid := off + int(b)
	end := mid + int(v)
	return int(a), p[off:mid:mid], p[mid:end:end], end, true
}

func (c *blockCursor) advance() bool {
	if c.err != nil || c.off == len(c.records) {
		return false
	}
	shared, suffix, value, next, ok := decodeRecord(c.records, c.off)
	if !ok || shared > len(c.key) {
		c.err = ErrCorrupt
		return false
	}
	c.key = append(c.key[:shared], suffix...)
	if !ikey.Valid(c.key) {
		c.err = ErrCorrupt
		return false
	}
	c.off, c.value = next, value
	return true
}

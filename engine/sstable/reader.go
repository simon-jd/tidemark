package sstable

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"sort"
	"sync/atomic"

	"github.com/simon-jd/tidemark/engine/cache"
	"github.com/simon-jd/tidemark/engine/internal/ikey"
	"github.com/simon-jd/tidemark/vfs"
)

type Metrics struct {
	BlockReads      atomic.Uint64 // data blocks fetched from the VFS
	SequentialCalls atomic.Uint64 // VFS ReadAt calls made by compaction
	CacheHits       atomic.Uint64
}
type ReaderOptions struct {
	FileID  uint64 // unique within the lifetime of this cache
	Cache   *cache.LRU
	Metrics *Metrics
}
type handle struct {
	start, end int64
	last       []byte
}
type Reader struct {
	fd     vfs.File
	index  []handle
	filter []byte
	opts   ReaderOptions
}

// A short fill may leave valid checksummed bytes from a previous window.
func readExactAt(fd vfs.File, p []byte, off int64) error {
	n, err := fd.ReadAt(p, off)
	if err == nil && n != len(p) {
		return io.ErrUnexpectedEOF
	}
	return err
}

func readBlock(fd vfs.File, start, end int64) ([]byte, error) {
	if start < 0 || end <= start || end-start <= checksumSize || end-start > maxBlock+checksumSize {
		return nil, ErrCorrupt
	}
	raw := make([]byte, end-start)
	if err := readExactAt(fd, raw, start); err != nil {
		return nil, err
	}
	return verifyBlock(raw, start)
}

func verifyBlock(raw []byte, start int64) ([]byte, error) {
	p := raw[: len(raw)-checksumSize : len(raw)-checksumSize]
	if crc32.Checksum(p, crcTable) != binary.LittleEndian.Uint32(raw[len(p):]) {
		return nil, fmt.Errorf("%w at byte %d", ErrCorrupt, start)
	}
	return p, nil
}

// Open retains the footer-validated sparse index and filter. Data blocks are
// fetched and verified on demand. Ownership of fd transfers on success.
func Open(fd vfs.File, opts ReaderOptions) (*Reader, error) {
	size, err := fd.Size()
	if err != nil {
		return nil, err
	}
	if size < footerSize {
		return nil, ErrCorrupt
	}
	var buf [footerSize]byte
	if err = readExactAt(fd, buf[:], size-footerSize); err != nil {
		return nil, err
	}
	f, err := decodeFooter(buf[:], size)
	if err != nil {
		return nil, err
	}
	idx, err := readBlock(fd, f.indexStart, f.filterStart)
	if err != nil {
		return nil, err
	}
	filter, err := readBlock(fd, f.filterStart, f.end)
	if err != nil {
		return nil, err
	}
	if int(f.blocks) > len(idx)/20 || len(filter) < 8 {
		return nil, ErrCorrupt
	}
	r := &Reader{fd: fd, opts: opts, filter: filter, index: make([]handle, 0, f.blocks)}
	var off int64
	for i := 0; i < int(f.blocks); i++ {
		if len(idx) < 20 {
			return nil, ErrCorrupt
		}
		n := int(binary.LittleEndian.Uint32(idx))
		idx = idx[4:]
		if n < 8 || n > len(idx)-8 {
			return nil, ErrCorrupt
		}
		last := idx[:n:n]
		end := int64(binary.LittleEndian.Uint64(idx[n:]))
		if end <= off || end > f.indexStart || end-off <= checksumSize || end-off > maxBlock+checksumSize ||
			!ikey.Valid(last) || (i > 0 && ikey.Compare(r.index[i-1].last, last) >= 0) {
			return nil, ErrCorrupt
		}
		r.index = append(r.index, handle{off, end, last})
		off = end
		idx = idx[n+8:]
	}
	if len(idx) != 0 || off != f.indexStart {
		return nil, ErrCorrupt
	}
	return r, nil
}
func (r *Reader) Close() error { return r.fd.Close() }

func (r *Reader) data(i int) ([]byte, error) {
	h := r.index[i]
	o := r.opts
	if hit := o.Cache.Get(o.FileID, h.start); hit != nil {
		if o.Metrics != nil {
			o.Metrics.CacheHits.Add(1)
		}
		return hit, nil
	}
	if o.Metrics != nil {
		o.Metrics.BlockReads.Add(1)
	}
	p, err := readBlock(r.fd, h.start, h.end)
	if err == nil {
		o.Cache.Add(o.FileID, h.start, p)
	}
	return p, err
}
func (r *Reader) Lookup(target []byte) (k, v []byte, err error) {
	if !mayContain(r.filter, ikey.User(target)) {
		return nil, nil, nil
	}
	it := r.Seek(target)
	if !it.Valid() {
		return nil, nil, it.Err()
	}
	if !bytes.Equal(ikey.User(it.Key()), ikey.User(target)) {
		return nil, nil, nil
	}
	return it.Key(), it.Value(), nil
}

// Seek starts at the first internal key >= target. Nil starts at the head.
func (r *Reader) Seek(target []byte) *Iterator { return r.seek(target, true) }

// Sequential streams all entries for compaction without touching the LRU.
func (r *Reader) Sequential() *Iterator { return r.seek(nil, false) }
func (r *Reader) seek(target []byte, cache bool) *Iterator {
	it := &Iterator{r: r, cache: cache}
	if target != nil {
		it.i = sort.Search(len(r.index), func(i int) bool { return ikey.Compare(r.index[i].last, target) >= 0 })
	}
	it.load(target)
	return it
}

// Key and Value are borrowed until Next. Err must be checked after iteration.
type Iterator struct {
	r      *Reader
	i      int
	cache  bool
	c      blockCursor
	window []byte
	base   int64
}

func (it *Iterator) load(target []byte) {
	if it.i == len(it.r.index) {
		return
	}
	var b []byte
	var err error
	if it.cache {
		b, err = it.r.data(it.i)
	} else {
		b, err = it.sequentialBlock()
	}
	if err != nil {
		it.c.err = err
		return
	}
	it.c.open(b, target)
}
func (it *Iterator) Next() {
	if !it.Valid() {
		return
	}
	if it.c.advance() || it.c.err != nil {
		return
	}
	it.i++
	it.load(nil)
}
func (it *Iterator) Key() []byte   { return it.c.key }
func (it *Iterator) Value() []byte { return it.c.value }
func (it *Iterator) Valid() bool   { return it.c.err == nil && it.i < len(it.r.index) }
func (it *Iterator) Err() error    { return it.c.err }

// The index validated on Open partitions the entire data region. Group only
// whole adjacent blocks, and verify each checksum before exposing any entry
// from that block. Next ends the caller's borrow before the window is reused.
func (it *Iterator) sequentialBlock() ([]byte, error) {
	const limit = 128 << 10
	r := it.r
	h := r.index[it.i]
	m := r.opts.Metrics
	if h.end > it.base+int64(len(it.window)) {
		if m != nil {
			m.SequentialCalls.Add(1)
		}
		if h.end-h.start > limit {
			// An oversized block is read alone and never retained as scratch space.
			if m != nil {
				m.BlockReads.Add(1)
			}
			return readBlock(r.fd, h.start, h.end)
		}
		end := it.i + 1
		for end < len(r.index) && r.index[end].end-h.start <= limit {
			end++
		}
		if m != nil {
			m.BlockReads.Add(uint64(end - it.i))
		}
		if it.window == nil {
			it.window = make([]byte, min(int64(limit), r.index[len(r.index)-1].end-h.start))
		}
		it.base = h.start
		it.window = it.window[:r.index[end-1].end-h.start]
		if err := readExactAt(r.fd, it.window, it.base); err != nil {
			return nil, err
		}
	}
	return verifyBlock(it.window[h.start-it.base:h.end-it.base], h.start)
}

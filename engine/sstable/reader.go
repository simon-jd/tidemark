package sstable

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"sort"
	"sync/atomic"

	"github.com/simon-jd/tidemark/engine/cache"
	"github.com/simon-jd/tidemark/engine/internal/ikey"
	"github.com/simon-jd/tidemark/vfs"
)

type Metrics struct {
	BlockReads atomic.Uint64 // data block requests reaching the VFS
	CacheHits  atomic.Uint64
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

func readBlock(fd vfs.File, start, end int64) ([]byte, error) {
	if start < 0 || end <= start || end-start <= checksumSize || end-start > maxBlock+checksumSize {
		return nil, ErrCorrupt
	}
	raw := make([]byte, end-start)
	if _, err := fd.ReadAt(raw, start); err != nil {
		return nil, err
	}
	p := raw[:len(raw)-checksumSize]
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
	if _, err = fd.ReadAt(buf[:], size-footerSize); err != nil {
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
		if end <= off || end > f.indexStart || !ikey.Valid(last) || (i > 0 && ikey.Compare(r.index[i-1].last, last) >= 0) {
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

func (r *Reader) data(i int, fillCache bool) ([]byte, error) {
	h := r.index[i]
	o := r.opts
	if fillCache {
		if hit := o.Cache.Get(o.FileID, h.start); hit != nil {
			if o.Metrics != nil {
				o.Metrics.CacheHits.Add(1)
			}
			return hit, nil
		}
	}
	if o.Metrics != nil {
		o.Metrics.BlockReads.Add(1)
	}
	p, err := readBlock(r.fd, h.start, h.end)
	if err == nil && fillCache {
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
	r     *Reader
	i     int
	cache bool
	c     blockCursor
}

func (it *Iterator) load(target []byte) {
	if it.i == len(it.r.index) {
		return
	}
	b, err := it.r.data(it.i, it.cache)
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

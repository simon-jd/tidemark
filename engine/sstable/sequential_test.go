package sstable

import (
	"bytes"
	"errors"
	"io"
	"testing"

	"github.com/simon-jd/tidemark/engine/cache"
	"github.com/simon-jd/tidemark/engine/internal/ikey"
	"github.com/simon-jd/tidemark/vfs"
)

type countedReader struct {
	vfs.File
	calls     int
	failAt    int
	omitError bool
}

func (f *countedReader) ReadAt(p []byte, off int64) (int, error) {
	f.calls++
	if f.failAt > 0 && f.calls == f.failAt {
		n, err := f.File.ReadAt(p[:len(p)/2], off)
		if err != nil {
			return n, err
		}
		if f.omitError {
			return n, nil
		}
		return n, io.ErrUnexpectedEOF
	}
	return f.File.ReadAt(p, off)
}

func TestSequentialReadsMatchSeek(t *testing.T) {
	f, err := vfs.NewMem().Create("varied.sst")
	must(t, err)
	w := NewWriter(f)
	for i := range 1024 {
		size := 4096 - i%73
		if i == 255 || i == 1023 {
			size = 300 << 10
		}
		kind := ikey.Set
		if i%47 == 0 {
			kind = ikey.Delete
			size = 0
		}
		must(t, w.Add(ikey.Encode(key(uint64(i/2)), uint64(2048-i), kind), bytes.Repeat([]byte{byte(i)}, size)))
	}
	must(t, w.Finish())
	counted := &countedReader{File: f}
	m := &Metrics{}
	r, err := Open(counted, ReaderOptions{FileID: 1, Cache: cache.New(1 << 20), Metrics: m})
	must(t, err)
	defer r.Close()
	counted.calls = 0
	slow := r.Seek(nil)
	fast := r.Sequential()
	n := 0
	for ; fast.Valid(); fast.Next() {
		if !slow.Valid() || !bytes.Equal(fast.Key(), slow.Key()) || !bytes.Equal(fast.Value(), slow.Value()) {
			t.Fatalf("row %d differs", n)
		}
		slow.Next()
		n++
	}
	must(t, fast.Err())
	must(t, slow.Err())
	if n != 1024 || slow.Valid() || m.CacheHits.Load() != 0 || m.BlockReads.Load() != 2*uint64(len(r.index)) {
		t.Fatalf("invalid iteration or cache pollution: rows=%d blocks=%d hits=%d", n, m.BlockReads.Load(), m.CacheHits.Load())
	}
	if calls := counted.calls - len(r.index); calls >= len(r.index)/4 || m.SequentialCalls.Load() != uint64(calls) {
		t.Fatalf("sequential iteration took %d reads for %d blocks", calls, len(r.index))
	}
	for _, silent := range []bool{false, true} {
		counted.omitError = silent
		counted.calls = 0
		counted.failAt = 2
		failed := r.Sequential()
		for failed.Valid() {
			failed.Next()
		}
		if !errors.Is(failed.Err(), io.ErrUnexpectedEOF) {
			t.Fatalf("lost short read: %v", failed.Err())
		}
	}
}

func TestSequentialChecksEveryBlock(t *testing.T) {
	keys := make([][]byte, 30000)
	for i := range keys {
		keys[i] = ikey.Encode(key(uint64(i)), uint64(i+1), ikey.Set)
	}
	fs, f := writeTable(t, keys)
	r, err := Open(f, ReaderOptions{})
	must(t, err)
	defer r.Close()
	raw, err := vfs.ReadFile(fs, "table.sst")
	must(t, err)
	for _, i := range []int{0, 1, len(r.index) / 2, len(r.index) - 1} {
		pos := r.index[i].end - 1
		raw[pos] ^= 1
		must(t, vfs.WriteFile(fs, "table.sst", raw))
		it := r.Sequential()
		for it.Valid() {
			it.Next()
		}
		if !errors.Is(it.Err(), ErrCorrupt) {
			t.Fatalf("block %d: %v", i, it.Err())
		}
		raw[pos] ^= 1
	}
}

package sstable

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/simon-jd/tidemark/engine/cache"
	"github.com/simon-jd/tidemark/engine/internal/ikey"
	"github.com/simon-jd/tidemark/vfs"
)

func must(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
func key(n uint64) []byte { return binary.BigEndian.AppendUint64([]byte("account-0000-"), n) }
func value(k []byte) []byte {
	if ikey.Kind(k) == ikey.Delete {
		return nil
	}
	return binary.BigEndian.AppendUint64([]byte("testvalue"), ikey.Seq(k))
}
func writeTable(t *testing.T, keys [][]byte) (*vfs.Mem, vfs.File) {
	t.Helper()
	m := vfs.NewMem()
	f, err := m.Create("table.sst")
	must(t, err)
	w := NewWriter(f)
	for _, k := range keys {
		must(t, w.Add(k, value(k)))
	}
	must(t, w.Finish())
	n, err := f.Size()
	must(t, err)
	if w.Size() != n {
		t.Fatal(w.Size(), n)
	}
	return m, f
}
func TestRoundTrip100kIncludingDeletes(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	keys := make([][]byte, 100000)
	for i := range keys {
		kind := ikey.Set
		if i%7 == 0 {
			kind = ikey.Delete
		}
		keys[i] = ikey.Encode(key(rng.Uint64()), uint64(i+1), kind)
	}
	slices.SortFunc(keys, ikey.Compare)
	_, f := writeTable(t, keys)
	defer f.Close()
	metrics := &Metrics{}
	r, err := Open(f, ReaderOptions{FileID: 1, Cache: cache.New(1 << 20), Metrics: metrics})
	must(t, err)
	it := r.Seek(nil)
	for i, k := range keys {
		if !it.Valid() || !bytes.Equal(k, it.Key()) || !bytes.Equal(value(k), it.Value()) {
			t.Fatalf("round trip %d: %v", i, it.Err())
		}
		it.Next()
		got, v, err := r.Lookup(ikey.Seek(ikey.User(k), ikey.MaxSeq))
		must(t, err)
		if !bytes.Equal(got, k) || !bytes.Equal(v, value(k)) {
			t.Fatalf("seek %d expected %x, got %x", i, k, got)
		}
	}
	must(t, it.Err())
	if it.Valid() || metrics.BlockReads.Load() != uint64(len(r.index)) || metrics.CacheHits.Load() != uint64(len(keys)) {
		t.Fatalf("unexpected reads=%d hits=%d", metrics.BlockReads.Load(), metrics.CacheHits.Load())
	}
	n, err := f.Size()
	must(t, err)
	t.Logf("entries %d, data blocks %d, bytes %d", len(keys), len(r.index), n)
}
func TestFilterFalsePositives(t *testing.T) {
	const n = 100000
	hashes := make([]uint64, n)
	for i := range hashes {
		hashes[i] = hashKey(key(uint64(i) * 2))
	}
	filter := makeFilter(hashes)
	if len(filter)*8 != n*10 {
		t.Fatal(len(filter))
	}
	falsePos := 0
	for i := range hashes {
		if !mayContain(filter, key(uint64(i)*2)) {
			t.Fatalf("false negative at %d", i)
		}
		if mayContain(filter, key(uint64(i)*2+1)) {
			falsePos++
		}
	}
	t.Logf("false positives %d of %d", falsePos, n)
	if falsePos >= n*2/100 {
		t.Fatal(falsePos)
	}
}
func TestCorruptBlocks(t *testing.T) {
	var keys [][]byte
	for i := range 2048 {
		keys = append(keys, ikey.Encode(key(uint64(i)), uint64(i+1), ikey.Set))
	}
	m, f := writeTable(t, keys)
	r, err := Open(f, ReaderOptions{})
	must(t, err)
	raw, err := vfs.ReadFile(m, "table.sst")
	must(t, err)
	for i, entry := range r.index {
		for _, pos := range []int64{entry.start, (entry.start + entry.end) / 2, entry.end - 1} {
			raw[pos] ^= 1
			must(t, vfs.WriteFile(m, "table.sst", raw))
			_, _, err := r.Lookup(entry.last)
			if !errors.Is(err, ErrCorrupt) {
				t.Fatalf("data block %d at %d: expected corruption, got %v", i, pos, err)
			}
			raw[pos] ^= 1
		}
	}
	for _, pos := range []int{int(r.index[len(r.index)-1].end), len(raw) - footerSize - 5, len(raw) - 1} {
		raw[pos] ^= 1
		must(t, vfs.WriteFile(m, "table.sst", raw))
		if _, err := Open(f, ReaderOptions{}); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("metadata at offset %d: %v", pos, err)
		}
		raw[pos] ^= 1
	}
}
func TestRestartSearchAndVersionsAcrossBlocks(t *testing.T) {
	m := vfs.NewMem()
	f, err := m.Create("v.sst")
	must(t, err)
	w := NewWriter(f)
	user := bytes.Repeat([]byte{0xfe}, 4096)
	for seq := 1500; seq > 0; seq-- {
		value := []byte(fmt.Sprint(seq))
		if seq == 400 {
			value = make([]byte, 1<<20)
		}
		must(t, w.Add(ikey.Encode(user, uint64(seq), ikey.Set), value))
	}
	k := ikey.Encode([]byte{0xff}, 1, ikey.Set)
	must(t, w.Add(k, nil))
	must(t, w.Finish())
	r, err := Open(f, ReaderOptions{})
	must(t, err)
	for seq := 0; seq <= 1501; seq++ {
		got, v, err := r.Lookup(ikey.Seek(user, uint64(seq)))
		must(t, err)
		if seq == 0 {
			if got != nil {
				t.Fatal("visible before first sequence")
			}
			continue
		}
		if got == nil || ikey.Seq(got) != uint64(min(seq, 1500)) {
			t.Fatal(seq, got)
		}
		if seq == 400 && len(v) != 1<<20 {
			t.Fatal("large value")
		}
	}
	if it := r.Seek(ikey.Seek(user, 0)); !it.Valid() || !bytes.Equal(it.Key(), k) {
		t.Fatal("seek to next user failed")
	}
}
func TestOrder(t *testing.T) {
	m := vfs.NewMem()
	f, err := m.Create("v.sst")
	must(t, err)
	w := NewWriter(f)
	k := ikey.Encode([]byte("key"), 1, ikey.Set)
	must(t, w.Add(k, nil))
	if w.Add(k, nil) == nil {
		t.Fatal("accepted duplicate internal key")
	}
}

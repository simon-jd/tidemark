package memtable

import (
	"bytes"
	"slices"
	"testing"

	"github.com/simon-jd/tidemark/engine/internal/ikey"
)

func TestInternalOrderAndSnapshotSeek(t *testing.T) {
	table := New()
	var want [][]byte
	for _, change := range []struct {
		k    string
		seq  uint64
		kind byte
	}{
		{"x", 1, ikey.Set}, {"", 2, ikey.Set}, {"x\x00", 3, ikey.Set}, {"x", 7, ikey.Delete}, {"x\x00", 4, ikey.Delete}, {"x", 5, ikey.Set}, {"", 6, ikey.Set}, {"\xff", ikey.MaxSeq, ikey.Set},
	} {
		key := ikey.Encode([]byte(change.k), change.seq, change.kind)
		want = append(want, key)
		table.Add(key, []byte{byte(change.seq)})
	}
	slices.SortFunc(want, ikey.Compare)
	got := table.Seek(nil)
	for i, k := range want {
		if !got.Valid() || !bytes.Equal(got.Key(), k) {
			t.Fatalf("entry %d: expected %x", i, k)
		}
		got.Next()
	}
	if got.Valid() {
		t.Fatal("extra entry")
	}
	for seq, want := range []int{-1, 1, 1, 1, 1, 5, 5, 7, 7} {
		k, v := table.Lookup(ikey.Seek([]byte("x"), uint64(seq)))
		if want < 0 {
			if k != nil {
				t.Fatalf("visible before creation at seq %d", seq)
			}
			continue
		}
		if k == nil || int(v[0]) != want || ikey.Seq(k) != uint64(want) || (ikey.Kind(k) == ikey.Delete) != (want == 7) {
			t.Fatalf("snapshot %d: got %x, %x", seq, k, v)
		}
	}
}

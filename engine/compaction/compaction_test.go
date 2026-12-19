package compaction

import (
	"slices"
	"testing"

	"github.com/simon-jd/tidemark/engine/internal/ikey"
	"github.com/simon-jd/tidemark/engine/manifest"
	"github.com/simon-jd/tidemark/engine/memtable"
)

func TestScoreAndOverlap(t *testing.T) {
	v := manifest.Version{}
	v, err := v.With(manifest.Edit{Add: []manifest.File{
		{ID: 1, Level: 0, First: []byte("x"), Last: []byte("z"), Size: 99},
		{ID: 2, Level: 0, First: []byte("w"), Last: []byte("x"), Size: 75},
		{ID: 3, Level: 1, First: []byte("b"), Last: []byte("d"), Size: 200},
		{ID: 4, Level: 2, First: []byte("a"), Last: []byte("a"), Size: 800},
		{ID: 5, Level: 2, First: []byte("c"), Last: []byte("e"), Size: 800},
	}})
	if err != nil {
		t.Fatal(err)
	}
	p, ok := Pick(v, 2, 100)
	if !ok || p.Level != 1 || len(p.Inputs) != 2 || p.Inputs[0].ID != 3 || p.Inputs[1].ID != 5 {
		t.Fatal(p)
	}
}
func TestTombstonesAndSnapshots(t *testing.T) {
	s := memtable.New()
	for i, k := range []string{"a", "b", "c", "a", "b", "c", "d", "a", "b", "c", "d"} {
		kind := ikey.Set
		if i >= 7 {
			kind = ikey.Delete
		}
		s.Add(ikey.Encode([]byte(k), uint64(i+1), kind), nil)
	}
	for _, tc := range []struct {
		name   string
		oldest uint64
		below  int
		want   []uint64
	}{
		{"drop-safe", 11, 0, nil},
		{"keep-for-lower", 11, 1, []uint64{9, 10}},
		{"bottom", 11, 2, nil},
		{"retain-pinned-visibility", 5, 0, []uint64{8, 4, 9, 5, 10, 6, 3, 11, 7}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var state manifest.Version
			out := 1
			if tc.below == 2 {
				out = 6
			}
			if tc.below == 1 {
				state.Levels[3] = []manifest.File{{ID: 1, Level: 3, First: []byte("b"), Last: []byte("c"), Size: 9}}
			}
			var seqs []uint64
			err := Stream(s.Seek(nil), state, out, tc.oldest, func(k, v []byte) error { seqs = append(seqs, ikey.Seq(k)); return nil })
			if err != nil || !slices.Equal(tc.want, seqs) {
				t.Fatalf("%v got %v expected %v", err, seqs, tc.want)
			}
		})
	}
}

func TestPickMinimizesDestinationBytesPerSourceByte(t *testing.T) {
	// Source file 1 is oldest. Source 3 touches more destination bytes than
	// file 2 but less per byte removed. Shared boundary keys count as overlap.
	files := []manifest.File{
		{ID: 1, Level: 1, First: []byte("a"), Last: []byte("b"), Size: 100},
		{ID: 2, Level: 1, First: []byte("c"), Last: []byte("f"), Size: 40},
		{ID: 3, Level: 1, First: []byte("g"), Last: []byte("z"), Size: 200},
		{ID: 4, Level: 2, First: []byte("a"), Last: []byte("a"), Size: 400},
		{ID: 5, Level: 2, First: []byte("b"), Last: []byte("e"), Size: 100},
		{ID: 6, Level: 2, First: []byte("g"), Last: []byte("s"), Size: 150},
		{ID: 7, Level: 2, First: []byte("z"), Last: []byte("zz"), Size: 50},
	}
	check := func(want ...uint64) {
		t.Helper()
		v, err := (manifest.Version{}).With(manifest.Edit{Add: files})
		if err != nil {
			t.Fatal(err)
		}
		p, ok := Pick(v, 4, 300)
		var got []uint64
		for _, f := range p.Inputs {
			got = append(got, f.ID)
		}
		if !ok || p.Level != 1 || !slices.Equal(got, want) {
			t.Fatalf("picked %v, expected %v", got, want)
		}
	}
	check(3, 6, 7)
	files[1].Size = 100
	check(2, 5) // equal cost goes to the oldest
	files[4].Last = []byte("b")
	check(2) // no overlap is cheapest
}

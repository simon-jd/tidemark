package compaction

import (
	"encoding/binary"
	"math/rand/v2"
	"testing"

	"github.com/simon-jd/tidemark/engine/manifest"
)

// Exhaustively compare every source with every destination. Generated
// bounds share endpoints across levels and table IDs need not be ordered.
func TestLinearPickerMatchesExhaustiveOverlap(t *testing.T) {
	rng := rand.New(rand.NewPCG(7619, 449))
	files := func(level, n int) []manifest.File {
		out := make([]manifest.File, n)
		ids := rng.Perm(n)
		x := rng.Uint32N(7)
		for i := range out {
			f := &out[i]
			f.Level = level
			f.ID = uint64(level*1000 + ids[i])
			f.Size = int64(1 + rng.IntN(512))
			f.First = binary.BigEndian.AppendUint32(nil, x)
			x += rng.Uint32N(31)
			f.Last = binary.BigEndian.AppendUint32(nil, x)
			x += 1 + rng.Uint32N(4)
		}
		return out
	}
	for trial := range 1024 {
		v := manifest.Version{}
		src := files(1, 1+rng.IntN(80))
		v.Levels[2] = files(2, rng.IntN(120))
		var want manifest.File
		var bestBytes int64
		for _, f := range src {
			var overlap int64
			for _, d := range v.Levels[2] {
				if d.Contains(f.First) || d.Contains(f.Last) || f.Contains(d.First) {
					overlap += d.Size
				}
			}
			if want.ID == 0 || overlap*want.Size < bestBytes*f.Size || overlap*want.Size == bestBytes*f.Size && f.ID < want.ID {
				want, bestBytes = f, overlap
			}
		}
		if got := leastOverlap(src, v.Levels[2]); got.ID != want.ID {
			t.Fatalf("trial %d got table %d, want %d", trial, got.ID, want.ID)
		}
	}
}

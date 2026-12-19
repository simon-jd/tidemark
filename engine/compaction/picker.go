// Package compaction selects a level by pressure and streams its output.
package compaction

import (
	"bytes"
	"math"

	"github.com/simon-jd/tidemark/engine/manifest"
)

type Plan struct {
	Level  int
	Inputs []manifest.File
}

// Pick scores L0 by file count and subsequent levels by bytes against
// geometrically increasing limits. L0 is drained as a unit. At other levels
// select the table with minimum destination bytes per source byte. Include
// every overlapping destination table in either case.
func Pick(v manifest.Version, l0 int, base int64) (Plan, bool) {
	best := float64(len(v.Levels[0])) / float64(l0)
	level := 0
	for i := 1; i < manifest.Levels-1; i++ {
		var size int64
		for _, f := range v.Levels[i] {
			size += f.Size
		}
		if score := float64(size) / float64(base); score > best {
			best = score
			level = i
		}
		if base < math.MaxInt64/10 {
			base *= 10
		} else {
			base = math.MaxInt64
		}
	}
	if best < 1 {
		return Plan{}, false
	}
	files := v.Levels[level]
	p := Plan{Level: level}
	if level == 0 {
		p.Inputs = append(p.Inputs, files...)
	} else {
		p.Inputs = []manifest.File{leastOverlap(files, v.Levels[level+1])}
	}
	lo, hi := p.Inputs[0].First, p.Inputs[0].Last
	for _, f := range p.Inputs[1:] {
		if bytes.Compare(f.First, lo) < 0 {
			lo = f.First
		}
		if bytes.Compare(f.Last, hi) > 0 {
			hi = f.Last
		}
	}
	p.Inputs = append(p.Inputs, v.Intersect(level+1, lo, hi)...)
	return p, true
}

// Both levels are sorted and disjoint. Advancing the left edge monotonically
// and visiting just the intersections costs O(len(src)+len(dst)). A target
// straddling a source boundary must still count toward both candidates.
func leastOverlap(src, dst []manifest.File) manifest.File {
	best, cost := src[0], math.Inf(1)
	for _, f := range src {
		for len(dst) > 0 && bytes.Compare(dst[0].Last, f.First) < 0 {
			dst = dst[1:]
		}
		var bytesToMerge float64
		for _, g := range dst {
			if bytes.Compare(g.First, f.Last) > 0 {
				break
			}
			bytesToMerge += float64(g.Size)
		}
		ratio := bytesToMerge / float64(f.Size)
		if ratio < cost || ratio == cost && f.ID < best.ID {
			best, cost = f, ratio
		}
	}
	return best
}

package engine

import (
	"flag"
	"fmt"
	"testing"
)

var (
	modelStart = flag.Uint64("engine-start", 1, "first deterministic model seed")
	modelSeeds = flag.Int("engine-seeds", 2, "number of deterministic model seeds")
	modelSteps = flag.Int("engine-steps", 400, "actions per model seed")
)

func TestEngineModel(t *testing.T) {
	if *modelSeeds <= 0 || *modelSteps <= 0 {
		t.Fatal("model dimensions must be positive")
	}
	var totals modelCounts
	t.Run("seeds", func(t *testing.T) {
		for i := 0; i < *modelSeeds; i++ {
			seed := *modelStart + uint64(i)
			t.Run(fmt.Sprint(seed), func(t *testing.T) {
				t.Parallel()
				totals.add(runModel(t, seed, *modelSteps))
			})
		}
	})
	t.Logf("seeds=%d..%d steps=%d total=%d %s", *modelStart, *modelStart+uint64(*modelSeeds)-1, *modelSteps, *modelSeeds**modelSteps, totals.String())
}

func TestCrashMatrix(t *testing.T) {
	for _, point := range []string{"sst-write", "manifest-edit", "before-current", "after-current", "retire-table"} {
		t.Run(point, func(t *testing.T) {
			for n := range 20 {
				runCrashCase(t, point, n)
			}
			t.Logf("%s recovered=20/20", point)
		})
	}
}

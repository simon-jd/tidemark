//go:build integration

package chaos

import (
	"context"
	"os"
	"testing"
	"time"
)

func TestTwoMinutesPerNemesis(t *testing.T) {
	for i, kind := range Nemeses {
		t.Run(kind, func(t *testing.T) {
			r, e := Run(context.Background(), Config{Kind: kind, Seed: uint64(7001 + i), Duration: 2 * time.Minute, Quiet: 15 * time.Second, Root: os.Getenv("TM_DATA"), Bin: os.Getenv("TM_BIN")})
			if e != nil || !r.Passed() {
				t.Fatalf("seed=%d %+v %v", r.Seed, r, e)
			}
		})
	}
}

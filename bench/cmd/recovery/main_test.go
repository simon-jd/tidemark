package main

import (
	"testing"
	"time"
)

func TestRanksAndPacing(t *testing.T) {
	var values []int64
	for i := 30; i > 0; i-- {
		values = append(values, int64(i))
	}
	if rank(values, 50) != 15 || rank(values, 95) != 29 || rank(values, 100) != 30 || values[0] != 30 {
		t.Fatal("nearest rank")
	}
	if gap(8191, 8192, 5*time.Minute) >= 5*time.Minute || gap(4096, 8192, 5*time.Minute) != 150*time.Second {
		t.Fatal("pacing")
	}
	if catches(30, 30, 0) || catches(31, 30, 4096) || !catches(30, 30, 4096) {
		t.Fatal("catch-up gate")
	}
}

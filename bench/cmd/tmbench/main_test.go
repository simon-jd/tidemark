package main

import (
	"bytes"
	"testing"
	"time"

	"github.com/simon-jd/tidemark/bench/internal/load"
)

func TestRunOrderIsPaired(t *testing.T) {
	points := series()
	if len(points) != 240 {
		t.Fatal(len(points))
	}
	seen := make(map[string]bool)
	for i, item := range points {
		if seen[item.name()] {
			t.Fatal("duplicate", item)
		}
		if i%2 == 1 && (points[i-1].Point != item.Point || points[i-1].Backend == item.Backend) {
			t.Fatal(item)
		}
		seen[item.name()] = true
	}
	if points[0].Backend == points[2].Backend {
		t.Fatal("order never rotates")
	}
}
func TestOutputGuard(t *testing.T) {
	dir := t.TempDir()
	sample := trial{Point: load.Point{Workload: "W-B", Bytes: 256, Concurrency: 8, Rep: 1}, Backend: "etcd"}
	raw := []byte("sample")
	r := record{trial: sample, Started: time.Now().UTC().Format(time.RFC3339)}
	if e := write(dir, r, raw); e != nil {
		t.Fatal(e)
	}
	if e := write(dir, r, raw); e == nil {
		t.Fatal("overwrote record")
	}
	r.Rep = 2
	if e := write(dir, r, bytes.Repeat([]byte{0}, 5000001)); e == nil {
		t.Fatal("accepted large raw file")
	}
}

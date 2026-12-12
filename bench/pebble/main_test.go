package main

import (
	"bytes"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func TestDeterministicPermutation(t *testing.T) {
	ids := order(500, 42, "fillrandom")
	if !slices.Equal(ids, order(500, 42, "fillrandom")) || slices.Equal(ids, order(500, 41, "fillrandom")) {
		t.Fatal("seed was ignored or not deterministic")
	}
	slices.Sort(ids)
	if !slices.Equal(ids, order(500, 42, "fillseq")) {
		t.Fatal("fill order is not a permutation")
	}
	var a, b datum
	a.generate(42, 201)
	b.generate(42, 202)
	if bytes.Compare(a.key[:], b.key[:]) >= 0 || bytes.Equal(a.value[:], b.value[:]) || len(a.key)+len(a.value) != 4096 {
		t.Fatal("invalid generated data")
	}
}
func TestBothDriversAndCleanup(t *testing.T) {
	root := t.TempDir()
	keep := filepath.Join(root, "sibling")
	if err := os.WriteFile(keep, nil, 0600); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"tidemark", "pebble"} {
		cfg := config{Backend: name, Root: root, Fill: "fillrandom", MiB: 1, Batch: 61, Reads: 77, Seed: 1}
		result, err := run(cfg)
		if err != nil {
			t.Fatal(err)
		}
		if result.Records != 256 || result.Batches != 5 || result.Users != 1<<20 || result.Verified != 77 {
			t.Fatalf("%s: %+v", name, result)
		}
		if name == "tidemark" {
			if result.Engine == nil || result.Engine.SSTBytes == 0 || result.Engine.WALBytes == 0 || result.Amplification < 2 || result.ReadBlocks < 1 || result.Engine.DurableSequence != result.Records {
				t.Fatalf("%+v", result)
			}
		} else if result.Engine != nil || result.Amplification != 0 {
			t.Fatal("incorrect Pebble metrics")
		}
		entries, err := os.ReadDir(root)
		if err != nil || len(entries) != 1 || entries[0].Name() != "sibling" {
			t.Fatal("cleanup failure", err, entries)
		}
	}
}
func TestRejectInvalid(t *testing.T) {
	cfg := config{Backend: "tidemark", Root: t.TempDir(), Fill: "fillseq", MiB: 1, Batch: 32, Reads: 0}
	bad := cfg
	bad.MiB = 20481
	if _, err := run(bad); err == nil {
		t.Fatal("oversized benchmark accepted")
	}
	bad = cfg
	bad.Fill = "oops"
	if _, err := run(bad); err == nil {
		t.Fatal("invalid load accepted")
	}
}

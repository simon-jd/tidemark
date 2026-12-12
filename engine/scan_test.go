package engine

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/simon-jd/tidemark/vfs"
)

type scanner interface {
	Scan([]byte, []byte, func(k, v []byte) bool) error
}

func collect(t testing.TB, s scanner, lo, hi []byte, limit int) []string {
	t.Helper()
	var rows []string
	check(t, s.Scan(lo, hi, func(k, v []byte) bool {
		rows = append(rows, string(k)+"="+string(v))
		return limit <= 0 || len(rows) < limit
	}))
	return rows
}
func compareMap(t testing.TB, s scanner, want map[string]string) {
	t.Helper()
	got := collect(t, s, nil, nil, 0)
	keys := slices.Sorted(maps.Keys(want))
	if len(got) != len(keys) {
		t.Fatalf("row count %d, want %d", len(got), len(keys))
	}
	for i, k := range keys {
		if got[i] != k+"="+want[k] {
			t.Fatalf("row %d got %q, want %s=%s", i, got[i], k, want[k])
		}
	}
}
func TestMergeSnapshotAndBounds(t *testing.T) {
	m := vfs.NewMem()
	scheduler := &ManualScheduler{}
	opts := tiny()
	opts.Scheduler = scheduler
	db := open(t, m, opts)
	defer db.Close()
	want := map[string]string{}
	for i := range 501 {
		key := fmt.Sprintf("key%05d", (i*17)%501)
		want[key] = strings.Repeat("a", 70)
		put(t, db, key, want[key])
	}
	put(t, db, "", "empty")
	want[""] = "empty"
	check(t, db.Flush())
	compareMap(t, db, want)
	snap := db.Snapshot()
	before := maps.Clone(want)
	for i := range 125 {
		key := fmt.Sprintf("key%05d", (i*29)%501)
		var b Batch
		if i%2 == 0 {
			b.Delete([]byte(key))
			delete(want, key)
		} else {
			want[key] = fmt.Sprintf("updated-%d", i)
			b.Set([]byte(key), []byte(want[key]))
		}
		check(t, db.Apply(&b))
	}
	if db.Stats().Pending == 0 {
		t.Fatal("expected an immutable memtable")
	}
	compareMap(t, db, want)
	compareMap(t, snap, before)
	for scheduler.Step() {
		compareMap(t, db, want)
		compareMap(t, snap, before)
	}
	check(t, db.Flush())
	compareMap(t, snap, before)
	got := collect(t, snap, []byte("key00007"), []byte("key00010"), 0)
	if len(got) != 3 || !strings.HasPrefix(got[0], "key00007=") || !strings.HasPrefix(got[2], "key00009=") {
		t.Fatal(got)
	}
	if n := len(collect(t, snap, []byte("key00007"), nil, 1)); n != 1 {
		t.Fatal(n)
	}
	if n := len(collect(t, snap, nil, []byte{}, 0)); n != 0 {
		t.Fatal(n)
	}
	check(t, snap.Close())
	if err := snap.Scan(nil, nil, func(k, v []byte) bool { return true }); !errors.Is(err, fs.ErrClosed) {
		t.Fatal(err)
	}
}
func TestCheckpointIndependent(t *testing.T) {
	m := vfs.NewMem()
	opts := tiny()
	opts.DisableWAL = true
	db := open(t, m, opts)
	defer db.Close()
	want := map[string]string{}
	for i := range 70 {
		k := fmt.Sprintf("k-%d", i)
		v := strings.Repeat("y", 150)
		put(t, db, k, v)
		want[k] = v
	}
	check(t, db.Checkpoint("cp"))
	if db.DurableSequence() != db.Sequence() {
		t.Fatal("checkpoint skipped mutable data")
	}
	put(t, db, "k-3", "replacement")
	check(t, db.Flush())
	copy, err := Open(m, "cp", opts)
	check(t, err)
	compareMap(t, copy, want)
	put(t, copy, "fork", "value")
	check(t, copy.Flush())
	expect(t, db, "fork", "", false)
	if err = db.Checkpoint("cp"); !errors.Is(err, fs.ErrExist) {
		t.Fatal("overwrote checkpoint", err)
	}
	m.Crash()
	fork, err := Open(m, "cp", opts)
	check(t, err)
	defer fork.Close()
	want["fork"] = "value"
	compareMap(t, fork, want)
}
func TestCheckpointHardlinksOnlyTables(t *testing.T) {
	dir := t.TempDir()
	opts := Options{Scheduler: InlineScheduler{}}
	db, err := Open(vfs.OS{}, dir, opts)
	check(t, err)
	defer db.Close()
	put(t, db, "user", "value")
	dst := filepath.Join(dir, "cp")
	check(t, db.Checkpoint(dst))
	files, err := os.ReadDir(dst)
	check(t, err)
	count := 0
	for _, f := range files {
		src, err := os.Stat(filepath.Join(dir, f.Name()))
		check(t, err)
		link, err := f.Info()
		check(t, err)
		sst := strings.HasSuffix(f.Name(), ".sst")
		if os.SameFile(src, link) != sst {
			t.Fatalf("unexpected inode sharing for %s", f.Name())
		}
		if sst {
			count++
		}
	}
	if count == 0 {
		t.Fatal("no checkpoint tables")
	}
}
func TestConcurrentReadsAgainstAtomicBatches(t *testing.T) {
	m := vfs.NewMem()
	opts := tiny()
	opts.Scheduler = nil
	db := open(t, m, opts)
	defer db.Close()
	var wg sync.WaitGroup
	for i := range 3 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range 100 {
				k := fmt.Sprintf("%d/", i)
				var b Batch
				v := fmt.Sprintf("%d", j)
				b.Set([]byte(k+"a"), []byte(v))
				b.Set([]byte(k+"b"), []byte(v))
				if err := db.Apply(&b); err != nil {
					t.Error(err)
					return
				}
				s := db.Snapshot()
				a, ok1, err1 := s.Get([]byte(k + "a"))
				bval, ok2, err2 := s.Get([]byte(k + "b"))
				if err1 != nil || err2 != nil || !ok1 || !ok2 || !bytes.Equal(a, bval) {
					t.Errorf("partial batch %q %q %v %v", a, bval, err1, err2)
				}
				if err := s.Close(); err != nil {
					t.Error(err)
				}
			}
		}()
	}
	wg.Wait()
	check(t, db.Flush())
	if len(collect(t, db, nil, nil, 0)) != 6 {
		t.Fatal("lost a worker")
	}
}

package engine

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"strings"
	"testing"

	"github.com/simon-jd/tidemark/vfs"
)

func tiny() Options {
	return Options{Scheduler: InlineScheduler{}, MemtableBytes: 4096, TargetFileBytes: 1024, LevelBaseBytes: 2048, L0Trigger: 2, ManifestEdits: 5}
}
func TestRecoveryRemovesUnreferenced(t *testing.T) {
	m := vfs.NewMem()
	db := open(t, m, Options{})
	put(t, db, "a", "old")
	check(t, db.Flush())
	put(t, db, "a", "new")
	check(t, vfs.WriteFile(m, "db/unused.sst", []byte("orphan")))
	check(t, vfs.SyncDir(m, "db"))
	m.Crash()
	db = open(t, m, Options{})
	defer db.Close()
	expect(t, db, "a", "new", true)
	if _, err := m.Stat("db/unused.sst"); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("orphan: %v", err)
	}
	if db.DurableSequence() != 1 || db.Sequence() != 2 {
		t.Fatal(db.Stats())
	}
	v, ok, err := db.GetDurable([]byte("a"))
	check(t, err)
	if !ok || string(v) != "old" {
		t.Fatalf("unexpected durable value %q", v)
	}
}
func TestManualSchedulerAndDurableBatch(t *testing.T) {
	m := vfs.NewMem()
	s := &ManualScheduler{}
	opts := Options{DisableWAL: true, MemtableBytes: 1, Scheduler: s}
	db := open(t, m, opts)
	var b Batch
	b.Set([]byte("k"), []byte("value"))
	b.Set([]byte("index"), []byte("3"))
	check(t, db.Apply(&b))
	put(t, db, "k", "later")
	expect(t, db, "k", "later", true)
	if db.DurableSequence() != 0 || !s.Step() || db.DurableSequence() != 2 {
		t.Fatal(db.Stats())
	}
	m.Crash()
	db = open(t, m, opts)
	defer db.Close()
	expect(t, db, "k", "value", true)
	expect(t, db, "index", "3", true)
	if db.Sequence() != 2 {
		t.Fatal(db.Sequence())
	}
}
func TestLeveledCompactionAndSnapshot(t *testing.T) {
	m := vfs.NewMem()
	opts := tiny()
	db := open(t, m, opts)
	put(t, db, "pinned", "before")
	snap := db.Snapshot()
	var want [201]string
	for round := 0; round < 7; round++ {
		for j := range len(want) {
			k := (j*71 + round) % len(want)
			key := fmt.Sprintf("k%04d", k)
			want[k] = fmt.Sprintf("%d/%d/%s", round, k, strings.Repeat("a", 128))
			put(t, db, key, want[k])
		}
		put(t, db, "pinned", "after")
		check(t, db.Flush())
		expect(t, snap, "pinned", "before", true)
		for level, files := range db.version.Levels {
			if level == 0 {
				continue
			}
			for i := 1; i < len(files); i++ {
				if bytes.Compare(files[i-1].Last, files[i].First) >= 0 {
					t.Fatal("overlap", level, i)
				}
			}
		}
	}
	if db.Stats().Compactions == 0 || db.Stats().Files[3] == 0 {
		t.Fatal(db.Stats())
	}
	var del Batch
	del.Delete([]byte("pinned"))
	check(t, db.Apply(&del))
	check(t, db.Flush())
	expect(t, snap, "pinned", "before", true)
	check(t, snap.Close())
	expect(t, db, "pinned", "", false)
	m.Crash()
	db = open(t, m, opts)
	defer db.Close()
	expect(t, db, "pinned", "", false)
	for k, v := range want {
		expect(t, db, fmt.Sprintf("k%04d", k), v, true)
	}
}
func TestBackgroundFailureLatches(t *testing.T) {
	m := vfs.NewMem()
	errDisk := errors.New("I/O error")
	f := vfs.NewFault(m, func(op, name string) error {
		if op == "sync" && filepath.Ext(name) == ".sst" {
			return errDisk
		}
		return nil
	})
	scheduler := &ManualScheduler{}
	db := open(t, f, Options{MemtableBytes: 1, Scheduler: scheduler})
	put(t, db, "k", "v")
	if !scheduler.Step() || !errors.Is(db.Err(), errDisk) || !errors.Is(db.Apply(&Batch{}), errDisk) {
		t.Fatal(db.Err())
	}
	m.Crash()
	db = open(t, m, Options{})
	defer db.Close()
	expect(t, db, "k", "v", true)
}

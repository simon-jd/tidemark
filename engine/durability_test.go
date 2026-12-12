package engine

import (
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/simon-jd/tidemark/vfs"
)

// The source survives every interrupted checkpoint. A successful checkpoint
// must also survive unlinking and compacting its former source tables.
func TestPowerCutDuringCheckpoint(t *testing.T) {
	for _, point := range []string{"second-link", "copy-manifest", "pre-rename", "pre-dir-sync", "published"} {
		t.Run(point, func(t *testing.T) {
			m := vfs.NewMem()
			cut := errors.New("power cut")
			links := 0
			renamed := false
			f := vfs.NewFault(m, func(op, path string) error {
				if op == "link" && filepath.Dir(path) == "cp" {
					links++
				}
				if op == "rename" && path == "cp/CURRENT" {
					renamed = true
				}
				if point == "second-link" && op == "link" && links == 2 ||
					point == "copy-manifest" && op == "write" && strings.HasPrefix(path, "cp/MANIFEST-") ||
					point == "pre-rename" && op == "rename" && path == "cp/CURRENT" ||
					point == "pre-dir-sync" && renamed && op == "sync" && path == "cp" {
					return cut
				}
				return nil
			})
			opts := tiny()
			opts.DisableWAL = true
			db := open(t, f, opts)
			before := map[string]string{}
			for n := range 32 {
				k := fmt.Sprintf("k%d", n)
				before[k] = strings.Repeat("v", 180)
				put(t, db, k, before[k])
			}
			err := db.Checkpoint("cp")
			if point == "published" {
				check(t, err)
				// Make the original files obsolete while the checkpoint still owns links.
				for k := range 32 {
					put(t, db, fmt.Sprintf("k%d", k), "later")
				}
				check(t, db.Flush())
			} else if !errors.Is(err, cut) {
				t.Fatalf("cut failed: %v", err)
			}
			if links < 2 {
				t.Fatal("checkpoint did not link multiple SSTs")
			}
			m.Crash()
			src := open(t, m, opts)
			defer src.Close()
			if point != "published" {
				compareMap(t, src, before)
				if _, err = m.Stat("cp/CURRENT"); !errors.Is(err, fs.ErrNotExist) {
					t.Fatalf("interrupted copy unexpectedly visible: %v", err)
				}
				if point == "pre-rename" || point == "pre-dir-sync" {
					if _, err = Open(m, "cp", opts); err == nil {
						t.Fatal("unpublished tables opened without CURRENT")
					}
				}
			} else {
				for k := range before {
					expect(t, src, k, "later", true)
				}
				cp, err := Open(m, "cp", opts)
				check(t, err)
				defer cp.Close()
				compareMap(t, cp, before)
			}
		})
	}
}

func TestBackpressureBoundsPendingWork(t *testing.T) {
	s := &ManualScheduler{}
	opts := Options{Scheduler: s, MemtableBytes: 128, TargetFileBytes: 512, L0Trigger: 3, LevelBaseBytes: 4096}
	db := open(t, vfs.NewMem(), opts)
	defer db.Close()
	for n := range 180 {
		put(t, db, fmt.Sprintf("%02d", n%31), strings.Repeat("a", 128))
		if pending := db.Stats().Pending; pending > 3 {
			t.Fatalf("scheduler paused, %d immutable tables", pending)
		}
		if len(s.queue) > 1 {
			t.Fatalf("multiple scheduled jobs %d", len(s.queue))
		}
	}
	s.Drain()
	if db.DurableSequence() != db.Sequence() {
		t.Fatal(db.Stats())
	}
}

func TestConcurrentCheckpointsNeverSplitBatch(t *testing.T) {
	m := vfs.NewMem()
	opts := tiny()
	opts.Scheduler = nil
	db := open(t, m, opts)
	defer db.Close()
	setPair := func(n int) error {
		var b Batch
		for _, k := range []string{"left", "right"} {
			b.Set([]byte(k), []byte(fmt.Sprint(n)))
		}
		return db.Apply(&b)
	}
	check(t, setPair(0))
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 1; i <= 250; i++ {
			if err := setPair(i); err != nil {
				t.Error(err)
				return
			}
		}
	}()
	for i := range 8 {
		dir := fmt.Sprintf("cp-%d", i)
		check(t, db.Checkpoint(dir))
		cp, err := Open(m, dir, opts)
		check(t, err)
		v, ok, err := cp.Get([]byte("left"))
		check(t, err)
		if !ok {
			t.Fatal("missing pair")
		}
		expect(t, cp, "right", string(v), true)
		check(t, cp.Close())
	}
	wg.Wait()
}

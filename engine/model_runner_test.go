package engine

import (
	"bytes"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/simon-jd/tidemark/vfs"
)

type counts struct{ writes, crashes, flushes, compactions, snapshots, bounds, pointReads int }
type modelCounts struct {
	mu sync.Mutex
	counts
}

func (c *modelCounts) add(x counts) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.writes += x.writes
	c.crashes += x.crashes
	c.flushes += x.flushes
	c.compactions += x.compactions
	c.snapshots += x.snapshots
	c.bounds += x.bounds
	c.pointReads += x.pointReads
}
func (c *modelCounts) String() string {
	return fmt.Sprintf("mutations=%d crashes=%d flushes=%d compactions=%d snapshots=%d range_reads=%d point_reads=%d", c.writes, c.crashes, c.flushes, c.compactions, c.snapshots, c.bounds, c.pointReads)
}

type oracle map[string][]byte
type modelView struct {
	s     *Snapshot
	state oracle
}

func (model oracle) assertScan(t *testing.T, s scanner, step int, lower, upper []byte) {
	t.Helper()
	n := 0
	var prev []byte
	err := s.Scan(lower, upper, func(k, v []byte) bool {
		want, ok := model[string(k)]
		if !ok || !bytes.Equal(want, v) || n != 0 && bytes.Compare(k, prev) <= 0 || bytes.Compare(k, lower) < 0 || upper != nil && bytes.Compare(k, upper) >= 0 {
			t.Fatalf("step %d, key %x, want-present=%t got bytes=%d want bytes=%d, prev=%x bounds=[%x,%x)", step, k, ok, len(v), len(want), prev, lower, upper)
		}
		n++
		prev = k
		return true
	})
	if err != nil {
		t.Fatalf("step %d, scan: %v", step, err)
	}
	want := len(model)
	if lower != nil || upper != nil {
		want = 0
		for k := range model {
			if k >= string(lower) && (upper == nil || k < string(upper)) {
				want++
			}
		}
	}
	if n != want {
		t.Fatalf("step %d got %d visible rows, want %d, bounds=[%x,%x)", step, n, want, lower, upper)
	}
}

func runModel(t *testing.T, seed uint64, steps int) counts {
	rng := rand.New(rand.NewPCG(seed, 0x1a26d10))
	m := vfs.NewMem()
	opts := Options{MemtableBytes: 64 << 10, LevelBaseBytes: 96 << 10, TargetFileBytes: 24 << 10, CacheBytes: 32 << 10, L0Trigger: 3, ManifestEdits: 12}
	var scheduler *ManualScheduler
	var c counts
	var db *DB
	var views []modelView
	state := oracle{}
	restart := func() {
		if db != nil {
			stats := db.Stats()
			c.flushes += int(stats.Flushes)
			c.compactions += int(stats.Compactions)
			c.crashes++
			// Do not Close or drain a pending job. A crash invalidates all handles.
			m.Crash()
			views = nil
		}
		scheduler = &ManualScheduler{}
		opts.Scheduler = scheduler
		db = open(t, m, opts)
	}
	restart()
	keys := []string{"", "a", "a\x00", "a\x00\xff", "\x00", "\xff", "\xff\xff"}
	for i := range 41 {
		keys = append(keys, fmt.Sprintf("prefix/%03d", i))
	}
	key := func() string { return keys[rng.IntN(len(keys))] }
	type view interface {
		scanner
		getter
	}
	pick := func() (view, oracle) {
		if len(views) > 0 && rng.IntN(2) == 0 {
			v := views[rng.IntN(len(views))]
			return v.s, v.state
		}
		return db, state
	}
	for step := 0; step < steps; step++ {
		op := rng.IntN(1000)
		switch {
		case op < 630:
			var b Batch
			n := 1
			if op >= 570 {
				n = 2 + rng.IntN(4)
			}
			for range n {
				k := key()
				if op >= 420 && op < 570 || op >= 570 && rng.IntN(4) == 0 {
					b.Delete([]byte(k))
					delete(state, k)
				} else {
					lengths := [...]int{0, 1, 11, 33, 80, 224, 384, 768, 1536}
					v := make([]byte, lengths[rng.IntN(len(lengths))])
					for i := range v {
						v[i] = byte(step + i*17 + c.writes)
					}
					b.Set([]byte(k), v)
					state[k] = v
				}
				c.writes++
			}
			check(t, db.Apply(&b))
		case op < 675:
			if len(views) >= 3 {
				check(t, views[0].s.Close())
				views = views[1:]
			}
			views = append(views, modelView{db.Snapshot(), maps.Clone(state)})
			c.snapshots++
		case op < 710:
			if len(views) > 0 {
				i := rng.IntN(len(views))
				views[i].state.assertScan(t, views[i].s, step, nil, nil)
				check(t, views[i].s.Close())
				views = slices.Delete(views, i, i+1)
			}
		case op < 780:
			v, expected := pick()
			k := key()
			got, ok, err := v.Get([]byte(k))
			check(t, err)
			want, exists := expected[k]
			if ok != exists || !bytes.Equal(got, want) {
				t.Fatalf("step %d lookup %q: got %x (%t) want %x (%t)", step, k, got, ok, want, exists)
			}
			c.pointReads++
		case op < 870:
			v, expected := pick()
			lo, hi := key(), key()
			if lo > hi {
				lo, hi = hi, lo
			}
			expected.assertScan(t, v, step, []byte(lo), []byte(hi))
			c.bounds++
		case op < 970:
			scheduler.Step()
		case op < 980:
			check(t, db.Flush())
		default:
			restart()
		}
		state.assertScan(t, db, step, nil, nil)
		if db.Sequence() != uint64(c.writes) {
			t.Fatalf("step %d, sequence %d, want %d", step, db.Sequence(), c.writes)
		}
	}
	for _, v := range views {
		v.state.assertScan(t, v.s, steps, nil, nil)
		check(t, v.s.Close())
	}
	check(t, db.Flush())
	restart()
	state.assertScan(t, db, steps, nil, nil)
	check(t, db.Close())
	return c
}

func runCrashCase(t *testing.T, point string, n int) {
	t.Helper()
	m := vfs.NewMem()
	power := errors.New("simulated power cut")
	opts := Options{Scheduler: InlineScheduler{}, MemtableBytes: 64 << 10, L0Trigger: 2, ManifestEdits: 128}
	if strings.HasSuffix(point, "current") {
		opts.ManifestEdits = 1
	}
	armed, renamed, hit := false, false, false
	f := vfs.NewFault(m, func(op, name string) error {
		if !armed {
			return nil
		}
		file := filepath.Base(name)
		cut := false
		switch point {
		case "sst-write":
			cut = op == "sync" && strings.HasSuffix(file, ".sst")
		case "manifest-edit":
			cut = op == "sync" && strings.HasPrefix(file, "MANIFEST-")
		case "before-current":
			cut = op == "rename" && file == "CURRENT"
		case "after-current":
			if op == "rename" && file == "CURRENT" {
				renamed = true
			}
			// Even cases crash before directory sync, odd cases immediately after.
			cut = renamed && (n%2 == 0 && op == "sync" && name == "db" || n%2 != 0 && op == "remove" && strings.HasPrefix(file, "MANIFEST-"))
		case "retire-table":
			cut = op == "remove" && strings.HasSuffix(file, ".sst")
		}
		if cut {
			hit = true
			return power
		}
		return nil
	})
	db := open(t, f, opts)
	expected := oracle{}
	for i := range 9 + n {
		k := fmt.Sprintf("key%02d", i)
		v := fmt.Sprintf("v%d-old-%d", n, i)
		put(t, db, k, v)
		expected[k] = []byte(v)
	}
	check(t, db.Flush())
	var b Batch
	for i := range 11 + n {
		k := fmt.Sprintf("key%02d", i)
		if (i+n)%4 == 0 {
			b.Delete([]byte(k))
			delete(expected, k)
		} else {
			v := []byte(fmt.Sprintf("v%d-new-%d", n, i))
			b.Set([]byte(k), v)
			expected[k] = v
		}
	}
	check(t, db.Apply(&b))
	armed = true
	if err := db.Flush(); !errors.Is(err, power) || !hit {
		t.Fatalf("cut %s #%d did not fire: %v", point, n, err)
	}
	m.CrashTorn(n * 11)
	db = open(t, m, opts)
	expected.assertScan(t, db, n, nil, nil)
	check(t, db.Flush())
	m.Crash()
	db = open(t, m, opts)
	expected.assertScan(t, db, n, nil, nil)
	check(t, db.Close())
}

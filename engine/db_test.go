package engine

import (
	"errors"
	"io/fs"
	"path/filepath"
	"strings"
	"testing"

	"github.com/simon-jd/tidemark/vfs"
)

func check(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
func open(t testing.TB, f vfs.FS, opts Options) *DB {
	t.Helper()
	db, err := Open(f, "db", opts)
	check(t, err)
	return db
}

type getter interface {
	Get([]byte) ([]byte, bool, error)
}

func expect(t testing.TB, db getter, k, v string, present bool) {
	t.Helper()
	got, ok, err := db.Get([]byte(k))
	check(t, err)
	if ok != present || string(got) != v {
		t.Fatalf("get %q = (%q,%t), expected (%q,%t)", k, got, ok, v, present)
	}
}
func put(t testing.TB, db *DB, k, v string) {
	t.Helper()
	var b Batch
	b.Set([]byte(k), []byte(v))
	check(t, db.Apply(&b))
}
func TestReplayAndBatchOwnership(t *testing.T) {
	m := vfs.NewMem()
	db := open(t, m, Options{})
	var batch Batch
	scratch := []byte("old")
	batch.Set([]byte("k"), scratch)
	batch.Set(scratch, nil)
	scratch[0] = '*'
	check(t, db.Apply(&batch))
	expect(t, db, "k", "old", true)
	v, _, err := db.Get([]byte("k"))
	check(t, err)
	v[0] = 'X'
	expect(t, db, "k", "old", true)
	var second Batch
	second.Set([]byte("k"), []byte("new"))
	second.Delete([]byte("old"))
	check(t, db.Apply(&second))
	m.Crash()
	db = open(t, m, Options{})
	defer db.Close()
	expect(t, db, "k", "new", true)
	expect(t, db, "old", "", false)
	if db.Sequence() != 4 {
		t.Fatal(db.Sequence())
	}
}
func TestTornTailAndAtomicBatch(t *testing.T) {
	sentinel := errors.New("power loss")
	for keep := 0; keep <= 100; keep++ {
		m := vfs.NewMem()
		fail := false
		fault := vfs.NewFault(m, func(op, name string) error {
			if fail && op == "sync" && strings.HasSuffix(name, ".wal") {
				return sentinel
			}
			return nil
		})
		db := open(t, fault, Options{})
		put(t, db, "old", "1")
		var b Batch
		b.Delete([]byte("old"))
		b.Set([]byte("a"), []byte("2"))
		b.Set([]byte("b"), []byte("3"))
		fail = true
		if err := db.Apply(&b); !errors.Is(err, sentinel) {
			t.Fatalf("keep=%d: %v", keep, err)
		}
		if err := db.Apply(&b); !errors.Is(err, sentinel) {
			t.Fatalf("must stop writing after sync failure: %v", err)
		}
		m.CrashTorn(keep)
		recovered := open(t, m, Options{})
		_, present, err := recovered.Get([]byte("a"))
		check(t, err)
		if present {
			expect(t, recovered, "old", "", false)
			expect(t, recovered, "a", "2", true)
			expect(t, recovered, "b", "3", true)
		} else {
			expect(t, recovered, "old", "1", true)
			expect(t, recovered, "a", "", false)
			expect(t, recovered, "b", "", false)
		}
		if present != (recovered.Sequence() == 4) || (!present && recovered.Sequence() != 1) || (!present && keep == 100) {
			t.Fatalf("keep=%d: seq %d", keep, recovered.Sequence())
		}
		put(t, recovered, "after", "ok")
		m.Crash()
		again := open(t, m, Options{})
		expect(t, again, "after", "ok", true)
		check(t, again.Close())
	}
}
func TestRejectsWALChecksumError(t *testing.T) {
	m := vfs.NewMem()
	db := open(t, m, Options{})
	put(t, db, "k", "value")
	check(t, db.Close())
	paths, err := m.List("db")
	check(t, err)
	for _, name := range paths {
		if strings.HasSuffix(name, ".wal") {
			p := filepath.Join("db", name)
			b, err := vfs.ReadFile(m, p)
			check(t, err)
			b[len(b)-1] ^= 0x80
			check(t, vfs.WriteFile(m, p, b))
			if _, err := Open(m, "db", Options{}); err == nil || errors.Is(err, fs.ErrNotExist) {
				t.Fatalf("corrupt WAL unexpectedly opened: %v", err)
			}
			return
		}
	}
	t.Fatal("no WAL")
}
func TestNoWAL(t *testing.T) {
	m := vfs.NewMem()
	opts := Options{DisableWAL: true}
	db := open(t, m, opts)
	put(t, db, "a", "v")
	expect(t, db, "a", "v", true)
	m.Crash()
	db = open(t, m, opts)
	defer db.Close()
	expect(t, db, "a", "", false)
}

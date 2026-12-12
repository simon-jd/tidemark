package vfs

import (
	"errors"
	"path/filepath"
	"testing"
	"time"
)

func TestPowerLossAcrossRenameLinkAndClose(t *testing.T) {
	dir := t.TempDir()
	path := func(n string) string { return filepath.Join(dir, n) }
	disk := OS{}
	if e := WriteFile(disk, path("old"), []byte("base")); e != nil {
		t.Fatal(e)
	}
	fs := NewPowerFS(disk)
	must := func(e error) {
		t.Helper()
		if e != nil {
			t.Fatal(e)
		}
	}
	old, e := fs.Open(path("old"))
	must(e)
	_, e = old.Write([]byte("7"))
	must(e)
	must(old.Sync())
	must(fs.Link(path("old"), path("link")))
	must(fs.Rename(path("old"), path("new")))
	_, e = old.Write([]byte("volatile"))
	must(e)
	must(old.Close())
	fresh, e := fs.Create(path("partial"))
	must(e)
	_, e = fresh.Write([]byte("3"))
	must(e)
	must(fs.Rename(path("partial"), path("other")))
	lost, e := fs.Cut()
	must(e)
	if lost != 9 {
		t.Fatalf("lost %d bytes", lost)
	}
	for name, want := range map[string]string{"new": "base7", "link": "base7", "other": ""} {
		b, e := ReadFile(disk, path(name))
		must(e)
		if string(b) != want {
			t.Fatalf("%s: %q", name, b)
		}
	}
	if _, e = fresh.Write([]byte("forbidden")); !errors.Is(e, ErrPowerLoss) {
		t.Fatal(e)
	}
	if e = fresh.Sync(); !errors.Is(e, ErrPowerLoss) {
		t.Fatal(e)
	}
	if _, e = fs.Create(path("fresh")); !errors.Is(e, ErrPowerLoss) {
		t.Fatal(e)
	}
	must(fresh.Close())
}

func TestPowerLossUsesCorrectBindingAfterReplace(t *testing.T) {
	disk := OS{}
	fs := NewPowerFS(disk)
	root := t.TempDir()
	first := filepath.Join(root, "live")
	if e := WriteFile(fs, first, []byte("abc")); e != nil {
		t.Fatal(e)
	}
	old, e := fs.Open(first)
	if e != nil {
		t.Fatal(e)
	}
	defer old.Close()
	if e := AtomicWrite(fs, first, []byte("0123456")); e != nil {
		t.Fatal(e)
	}
	if _, e = old.Write([]byte("abandoned")); e != nil {
		t.Fatal(e)
	}
	if _, e = fs.Cut(); e != nil {
		t.Fatal(e)
	}
	b, e := ReadFile(disk, first)
	if e != nil || string(b) != "0123456" {
		t.Fatal(string(b), e)
	}
}

func TestWaitForActualDirtyWAL(t *testing.T) {
	dir := t.TempDir()
	fs := NewPowerFS(OS{})
	path := filepath.Join(dir, "node.wal")
	if e := WriteFile(fs, path, []byte("synced")); e != nil {
		t.Fatal(e)
	}
	f, e := fs.Open(path)
	if e != nil {
		t.Fatal(e)
	}
	defer f.Close()
	pending, release, e := fs.HoldNextWAL()
	if e != nil {
		t.Fatal(e)
	}
	defer release()
	done := make(chan error, 1)
	go func() {
		if _, e := f.Write([]byte("transient")); e != nil {
			done <- e
			return
		}
		done <- f.Sync()
	}()
	select {
	case n := <-pending:
		if n != 9 {
			t.Fatal(n)
		}
	case <-time.After(time.Second):
		t.Fatal("no WAL sync observed")
	}
	if lost, e := fs.Cut(); e != nil || lost != 9 {
		t.Fatal(lost, e)
	}
	if e = <-done; !errors.Is(e, ErrPowerLoss) {
		t.Fatal("unexpected sync", e)
	}
	raw, e := ReadFile(OS{}, path)
	if e != nil || string(raw) != "synced" {
		t.Fatal(string(raw), e)
	}
}

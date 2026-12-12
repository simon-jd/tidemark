package vfs

import (
	"errors"
	"io"
	"io/fs"
	"path/filepath"
	"testing"
)

func require(t *testing.T, e error) {
	t.Helper()
	if e != nil {
		t.Fatal(e)
	}
}
func read(t *testing.T, f FS, name string) string {
	t.Helper()
	p, e := ReadFile(f, name)
	require(t, e)
	return string(p)
}
func TestConformance(t *testing.T) {
	for name, f := range map[string]FS{"mem": NewMem(), "os": OS{}} {
		t.Run(name, func(t *testing.T) {
			root := filepath.Join(t.TempDir(), "r")
			require(t, f.MkdirAll(root))
			name := root + "/x"
			fd, e := f.Create(name)
			require(t, e)
			n, e := fd.Write([]byte("abcd"))
			require(t, e)
			if n != 4 {
				t.Fatal(n)
			}
			require(t, fd.Sync())
			require(t, fd.Close())
			require(t, SyncDir(f, root))
			require(t, f.Link(name, name+"2"))
			require(t, f.Rename(name, name+"3"))
			require(t, f.Remove(name+"3"))
			if _, e := f.Open(name); !errors.Is(e, fs.ErrNotExist) {
				t.Fatal(e)
			}
			fd, e = f.Open(name + "2")
			require(t, e)
			var b [5]byte
			n, e = fd.ReadAt(b[:], 1)
			if e != io.EOF || n != 3 || string(b[:3]) != "bcd" {
				t.Fatal(n, e, b)
			}
			require(t, fd.Truncate(2))
			require(t, fd.Sync())
			require(t, fd.Close())
			fd, e = f.Open(name + "2")
			require(t, e)
			_, e = fd.Write([]byte("cd"))
			require(t, e)
			require(t, fd.Close())
			if got := read(t, f, name+"2"); got != "abcd" {
				t.Fatal(got)
			}
			ls, e := f.List(root)
			require(t, e)
			if len(ls) != 1 || ls[0] != "x2" {
				t.Fatal(ls)
			}
		})
	}
}
func TestDurablePrefixAndRename(t *testing.T) {
	m := NewMem()
	require(t, m.MkdirAll("d"))
	fd, e := m.Create("d/x")
	require(t, e)
	_, e = fd.Write([]byte("x"))
	require(t, e)
	require(t, fd.Sync())
	require(t, SyncDir(m, "d"))
	_, e = fd.Write([]byte("y"))
	require(t, e)
	require(t, fd.Close())
	require(t, m.Rename("d/x", "d/z"))
	m.Crash()
	if read(t, m, "d/x") != "x" {
		t.Fatal("lost sync")
	}
	if _, e = m.Stat("d/z"); !errors.Is(e, fs.ErrNotExist) {
		t.Fatal(e)
	}
	require(t, m.Rename("d/x", "d/z"))
	require(t, SyncDir(m, "d"))
	m.Crash()
	if read(t, m, "d/z") != "x" {
		t.Fatal("rename")
	}
}
func TestSyncErrorFatal(t *testing.T) {
	diskErr := errors.New("media")
	f := NewFault(NewMem(), func(op, name string) error {
		if op == "sync" {
			return diskErr
		}
		return nil
	})
	file, e := f.Create("x")
	require(t, e)
	_, e = file.Write([]byte("before"))
	require(t, e)
	if !errors.Is(file.Sync(), diskErr) {
		t.Fatal("missing fsync error")
	}
	if _, e = file.Write(nil); !errors.Is(e, diskErr) {
		t.Fatal(e)
	}
	if _, e = f.Create("y"); !errors.Is(e, diskErr) {
		t.Fatal(e)
	}
}

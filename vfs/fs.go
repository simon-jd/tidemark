// Package vfs makes durability boundaries explicit. Both Create and Open
// append on Write. A successful Write alone never implies stable storage.
package vfs

import (
	"io"
	"io/fs"
	"path/filepath"
)

type FileInfo = fs.FileInfo
type FS interface {
	Create(name string) (File, error)
	Open(name string) (File, error)
	OpenDir(name string) (File, error)
	Rename(old, new string) error
	Remove(name string) error
	Link(old, new string) error
	MkdirAll(dir string) error
	List(dir string) ([]string, error)
	Stat(name string) (FileInfo, error)
}
type File interface {
	io.ReaderAt
	io.Writer
	Sync() error
	Truncate(n int64) error
	Close() error
	Size() (int64, error)
}

func SyncDir(f FS, dir string) error {
	d, e := f.OpenDir(dir)
	if e != nil {
		return e
	}
	defer d.Close()
	return d.Sync()
}
func ReadFile(f FS, path string) ([]byte, error) {
	fd, e := f.Open(path)
	if e != nil {
		return nil, e
	}
	defer fd.Close()
	n, e := fd.Size()
	if e != nil {
		return nil, e
	}
	buf := make([]byte, n)
	_, e = fd.ReadAt(buf, 0)
	return buf, e
}
func WriteFile(f FS, name string, data []byte) error {
	fd, e := f.Create(name)
	if e != nil {
		return e
	}
	n, e := fd.Write(data)
	if e == nil && n != len(data) {
		e = io.ErrShortWrite
	}
	if e == nil {
		e = fd.Sync()
	}
	cerr := fd.Close()
	if e == nil {
		e = cerr
	}
	return e
}

// AtomicWrite installs a stable file and then persists the directory entry.
// Writers targeting the same path must serialize calls.
func AtomicWrite(f FS, name string, data []byte) error {
	tmp := name + ".tmp"
	if e := WriteFile(f, tmp, data); e != nil {
		return e
	}
	if e := f.Rename(tmp, name); e != nil {
		return e
	}
	return SyncDir(f, filepath.Dir(name))
}

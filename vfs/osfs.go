package vfs

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
)

type OS struct{}
type osFile struct{ *os.File }

func (o osFile) Size() (int64, error) {
	s, e := o.Stat()
	if e != nil {
		return 0, e
	}
	return s.Size(), nil
}
func osOpen(path string, flag int) (File, error) {
	f, e := os.OpenFile(path, flag, 0600)
	if e != nil {
		return nil, e
	}
	return osFile{f}, nil
}
func (OS) Create(name string) (File, error) {
	return osOpen(name, os.O_CREATE|os.O_TRUNC|os.O_RDWR|os.O_APPEND)
}
func (OS) Open(name string) (File, error)    { return osOpen(name, os.O_RDWR|os.O_APPEND) }
func (OS) OpenDir(name string) (File, error) { return osOpen(name, os.O_RDONLY) }
func (OS) Rename(old, new string) error      { return os.Rename(old, new) }
func (OS) Remove(name string) error          { return os.Remove(name) }
func (OS) Link(old, new string) error        { return os.Link(old, new) }
func (o OS) MkdirAll(dir string) error {
	dir = filepath.Clean(dir)
	if info, e := os.Stat(dir); e == nil {
		if !info.IsDir() {
			return fs.ErrExist
		}
		return nil
	} else if !errors.Is(e, fs.ErrNotExist) {
		return e
	}
	parent := filepath.Dir(dir)
	if parent == dir {
		return fs.ErrInvalid
	}
	if e := o.MkdirAll(parent); e != nil {
		return e
	}
	if e := os.Mkdir(dir, 0700); e != nil && !errors.Is(e, fs.ErrExist) {
		return e
	}
	return SyncDir(o, parent)
}
func (OS) List(dir string) ([]string, error) {
	ls, e := os.ReadDir(dir)
	if e != nil {
		return nil, e
	}
	names := make([]string, len(ls))
	for i, v := range ls {
		names[i] = v.Name()
	}
	return names, nil
}
func (OS) Stat(name string) (FileInfo, error) { return os.Stat(name) }

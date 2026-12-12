package vfs

import "sync"

// Fault poisons all subsequent mutations after an injected or actual I/O
// error. Hooks may select a particular operation and path. The node must
// stop on the first failed durable write.
type Fault struct {
	FS
	hook func(op, name string) error
	mu   sync.Mutex
	err  error
}

func NewFault(f FS, hook func(op, name string) error) *Fault { return &Fault{FS: f, hook: hook} }

type faultFile struct {
	File
	owner *Fault
	name  string
}

func (f *Fault) mutate(op, name string, work func() error) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return f.err
	}
	if f.hook != nil {
		f.err = f.hook(op, name)
		if f.err != nil {
			return f.err
		}
	}
	e := work()
	if op == "sync" || op == "write" || op == "truncate" {
		f.err = e
	}
	return e
}
func (f *Fault) wrap(name string, fd File, e error) (File, error) {
	if e != nil {
		return nil, e
	}
	return &faultFile{fd, f, name}, nil
}
func (f *Fault) Create(n string) (File, error) {
	var fd File
	e := f.mutate("create", n, func() error { var e error; fd, e = f.FS.Create(n); return e })
	return f.wrap(n, fd, e)
}
func (f *Fault) Open(n string) (File, error)    { fd, e := f.FS.Open(n); return f.wrap(n, fd, e) }
func (f *Fault) OpenDir(n string) (File, error) { fd, e := f.FS.OpenDir(n); return f.wrap(n, fd, e) }
func (f *Fault) Rename(a, b string) error {
	return f.mutate("rename", b, func() error { return f.FS.Rename(a, b) })
}
func (f *Fault) Remove(n string) error {
	return f.mutate("remove", n, func() error { return f.FS.Remove(n) })
}
func (f *Fault) Link(a, b string) error {
	return f.mutate("link", b, func() error { return f.FS.Link(a, b) })
}
func (f *Fault) MkdirAll(n string) error {
	return f.mutate("mkdir", n, func() error { return f.FS.MkdirAll(n) })
}
func (f *faultFile) Sync() error { return f.owner.mutate("sync", f.name, f.File.Sync) }
func (f *faultFile) Truncate(n int64) error {
	return f.owner.mutate("truncate", f.name, func() error { return f.File.Truncate(n) })
}
func (f *faultFile) Write(p []byte) (n int, e error) {
	e = f.owner.mutate("write", f.name, func() error { n, e = f.File.Write(p); return e })
	return
}

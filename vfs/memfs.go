package vfs

import (
	"io"
	"io/fs"
	"path/filepath"
	"sort"
	"sync"
	"time"
)

// Mem keeps separate live and durable directory entries. Hard links share
// inodes. Data is append-only, so a synced prefix can share its backing
// allocation until a truncation would overwrite bytes in that prefix.
type Mem struct {
	mu              sync.Mutex
	entries, stable map[string]*inode
	epoch           uint64
}
type inode struct {
	data, durable []byte
	dir           bool
}
type memFile struct {
	m      *Mem
	name   string
	n      *inode
	epoch  uint64
	closed bool
}
type info struct {
	name string
	size int64
	dir  bool
}

func (i info) Name() string { return i.name }
func (i info) Size() int64  { return i.size }
func (i info) Mode() fs.FileMode {
	if i.dir {
		return fs.ModeDir | 0700
	}
	return 0600
}
func (i info) ModTime() time.Time { return time.Time{} }
func (i info) IsDir() bool        { return i.dir }
func (i info) Sys() any           { return nil }
func NewMem() *Mem {
	m := &Mem{entries: make(map[string]*inode), stable: make(map[string]*inode)}
	for _, p := range []string{".", "/"} {
		n := &inode{dir: true}
		m.entries[p] = n
		m.stable[p] = n
	}
	return m
}
func (m *Mem) Crash() { m.CrashTorn(0) }

// CrashTorn retains at most extra unsynced bytes per durably named inode.
func (m *Mem) CrashTorn(extra int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.epoch++
	clear(m.entries)
	for name, n := range m.stable {
		if extra > 0 && len(n.data) > len(n.durable) {
			n.durable = n.data[:min(len(n.data), len(n.durable)+extra)]
		}
		n.data = n.durable
		m.entries[name] = n
	}
}
func (m *Mem) handle(name string, n *inode) *memFile {
	return &memFile{m: m, name: name, n: n, epoch: m.epoch}
}
func (m *Mem) MkdirAll(dir string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	var parents []string
	for p := filepath.Clean(dir); ; p = filepath.Dir(p) {
		if n, ok := m.entries[p]; ok {
			if !n.dir {
				return fs.ErrExist
			}
			break
		}
		if filepath.Dir(p) == p {
			return fs.ErrInvalid
		}
		parents = append(parents, p)
	}
	for _, p := range parents {
		n := &inode{dir: true}
		m.entries[p] = n
		m.stable[p] = n
	}
	return nil
}
func (m *Mem) Create(name string) (File, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	name = filepath.Clean(name)
	if p := m.entries[filepath.Dir(name)]; p == nil || !p.dir {
		return nil, fs.ErrNotExist
	}
	n := m.entries[name]
	if n == nil {
		n = &inode{}
		m.entries[name] = n
	} else if n.dir {
		return nil, fs.ErrInvalid
	}
	n.data = nil
	return m.handle(name, n), nil
}
func (m *Mem) open(name string, dir bool) (File, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	name = filepath.Clean(name)
	n, ok := m.entries[name]
	if !ok {
		return nil, fs.ErrNotExist
	}
	if dir != n.dir {
		return nil, fs.ErrInvalid
	}
	return m.handle(name, n), nil
}
func (m *Mem) Open(name string) (File, error)    { return m.open(name, false) }
func (m *Mem) OpenDir(name string) (File, error) { return m.open(name, true) }
func (m *Mem) move(old, new string, link bool) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	old, new = filepath.Clean(old), filepath.Clean(new)
	n, p := m.entries[old], m.entries[filepath.Dir(new)]
	if n == nil || p == nil {
		return fs.ErrNotExist
	}
	if n.dir || !p.dir {
		return fs.ErrInvalid
	}
	if dst := m.entries[new]; dst != nil {
		if link || dst.dir {
			return fs.ErrExist
		}
		if dst == n {
			return nil
		}
	}
	m.entries[new] = n
	if !link {
		delete(m.entries, old)
	}
	return nil
}
func (m *Mem) Rename(a, b string) error { return m.move(a, b, false) }
func (m *Mem) Link(a, b string) error   { return m.move(a, b, true) }
func (m *Mem) Remove(name string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	name = filepath.Clean(name)
	n := m.entries[name]
	if n == nil {
		return fs.ErrNotExist
	}
	if n.dir {
		for k := range m.entries {
			if filepath.Dir(k) == name {
				return fs.ErrInvalid
			}
		}
	}
	delete(m.entries, name)
	return nil
}
func (m *Mem) List(dir string) ([]string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	dir = filepath.Clean(dir)
	if n := m.entries[dir]; n == nil || !n.dir {
		return nil, fs.ErrNotExist
	}
	var out []string
	for p := range m.entries {
		if p != dir && filepath.Dir(p) == dir {
			out = append(out, filepath.Base(p))
		}
	}
	sort.Strings(out)
	return out, nil
}
func (m *Mem) Stat(name string) (FileInfo, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	name = filepath.Clean(name)
	n := m.entries[name]
	if n == nil {
		return nil, fs.ErrNotExist
	}
	return info{filepath.Base(name), int64(len(n.data)), n.dir}, nil
}
func (f *memFile) invalid() bool { return f.closed || f.epoch != f.m.epoch }
func (f *memFile) ReadAt(b []byte, off int64) (int, error) {
	f.m.mu.Lock()
	defer f.m.mu.Unlock()
	if f.invalid() {
		return 0, fs.ErrClosed
	}
	if off < 0 || f.n.dir {
		return 0, fs.ErrInvalid
	}
	if len(b) == 0 {
		return 0, nil
	}
	if off >= int64(len(f.n.data)) {
		return 0, io.EOF
	}
	n := copy(b, f.n.data[off:])
	if n < len(b) {
		return n, io.EOF
	}
	return n, nil
}
func (f *memFile) Write(b []byte) (int, error) {
	f.m.mu.Lock()
	defer f.m.mu.Unlock()
	if f.invalid() {
		return 0, fs.ErrClosed
	}
	if f.n.dir {
		return 0, fs.ErrInvalid
	}
	f.n.data = append(f.n.data, b...)
	return len(b), nil
}
func (f *memFile) Size() (int64, error) {
	f.m.mu.Lock()
	defer f.m.mu.Unlock()
	if f.invalid() {
		return 0, fs.ErrClosed
	}
	return int64(len(f.n.data)), nil
}
func (f *memFile) Sync() error {
	m := f.m
	m.mu.Lock()
	defer m.mu.Unlock()
	if f.invalid() {
		return fs.ErrClosed
	}
	if !f.n.dir {
		f.n.durable = f.n.data
		return nil
	}
	for p := range m.stable {
		if p != f.name && filepath.Dir(p) == f.name {
			delete(m.stable, p)
		}
	}
	for p, n := range m.entries {
		if p != f.name && filepath.Dir(p) == f.name {
			m.stable[p] = n
		}
	}
	return nil
}
func (f *memFile) Truncate(n int64) error {
	f.m.mu.Lock()
	defer f.m.mu.Unlock()
	if f.invalid() {
		return fs.ErrClosed
	}
	if n < 0 || f.n.dir {
		return fs.ErrInvalid
	}
	if n > int64(len(f.n.data)) {
		f.n.data = append(f.n.data, make([]byte, n-int64(len(f.n.data)))...)
	} else {
		f.n.data = f.n.data[:n:n]
	}
	return nil
}
func (f *memFile) Close() error {
	f.m.mu.Lock()
	defer f.m.mu.Unlock()
	if f.invalid() {
		return fs.ErrClosed
	}
	f.closed = true
	return nil
}

package vfs

import (
	"errors"
	"path/filepath"
	"strings"
	"sync"
)

var ErrPowerLoss = errors.New("simulated power loss")

// PowerFS models loss of unsynced file tails on a real disk. It tracks the
// synced length of each open lineage even across close, rename and hard link.
// Existing files start at their recovered lengths. Directory entries and
// overwrites are outside this append-only model. Use Mem for namespace cuts.
type PowerFS struct {
	base  FS
	mu    sync.Mutex
	lost  bool
	paths map[string]*length
	hold  *walHold
}
type length struct{ size, stable int64 }
type powerFile struct {
	File
	fs    *PowerFS
	wal   bool
	state *length // nil for a directory
}

func NewPowerFS(base FS) *PowerFS { return &PowerFS{base: base, paths: map[string]*length{}} }
func (p *PowerFS) open(path string, create, dir bool) (File, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.lost {
		return nil, ErrPowerLoss
	}
	path = filepath.Clean(path)
	var f File
	var e error
	switch {
	case dir:
		f, e = p.base.OpenDir(path)
	case create:
		f, e = p.base.Create(path)
	default:
		f, e = p.base.Open(path)
	}
	if e != nil {
		return nil, e
	}
	handle := &powerFile{File: f, fs: p, wal: strings.HasSuffix(path, ".wal")}
	if dir {
		return handle, nil
	}
	l := p.paths[path]
	if l == nil {
		size, e := f.Size()
		if e != nil {
			f.Close()
			return nil, e
		}
		l = &length{size, size}
		p.paths[path] = l
	}
	if create {
		*l = length{}
	}
	handle.state = l
	return handle, nil
}
func (p *PowerFS) Create(path string) (File, error)   { return p.open(path, true, false) }
func (p *PowerFS) Open(path string) (File, error)     { return p.open(path, false, false) }
func (p *PowerFS) OpenDir(path string) (File, error)  { return p.open(path, false, true) }
func (p *PowerFS) Stat(path string) (FileInfo, error) { return p.base.Stat(path) }
func (p *PowerFS) List(path string) ([]string, error) { return p.base.List(path) }
func (p *PowerFS) MkdirAll(path string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.lost {
		return ErrPowerLoss
	}
	return p.base.MkdirAll(path)
}
func (p *PowerFS) Remove(path string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.lost {
		return ErrPowerLoss
	}
	if e := p.base.Remove(path); e != nil {
		return e
	}
	delete(p.paths, filepath.Clean(path))
	return nil
}
func (p *PowerFS) Link(old, new string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.lost {
		return ErrPowerLoss
	}
	old, new = filepath.Clean(old), filepath.Clean(new)
	l := p.paths[old]
	if l == nil {
		st, e := p.base.Stat(old)
		if e != nil {
			return e
		}
		l = &length{st.Size(), st.Size()}
		p.paths[old] = l
	}
	if e := p.base.Link(old, new); e != nil {
		return e
	}
	p.paths[new] = l
	return nil
}
func (p *PowerFS) Rename(old, new string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.lost {
		return ErrPowerLoss
	}
	old, new = filepath.Clean(old), filepath.Clean(new)
	if e := p.base.Rename(old, new); e != nil {
		return e
	}
	if old == new {
		return nil
	}
	if l := p.paths[old]; l != nil {
		if p.paths[new] != l {
			delete(p.paths, old)
			p.paths[new] = l
		}
		return nil
	}
	delete(p.paths, new)
	// A staged directory can contain any number of tracked files.
	moved := map[string]*length{}
	for path, l := range p.paths {
		if strings.HasPrefix(path, old+string(filepath.Separator)) {
			moved[new+path[len(old):]] = l
			delete(p.paths, path)
		}
	}
	for path, l := range moved {
		p.paths[path] = l
	}
	return nil
}
func (f *powerFile) Write(b []byte) (int, error) {
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	if f.fs.lost {
		return 0, ErrPowerLoss
	}
	n, e := f.File.Write(b)
	if f.state != nil {
		f.state.size += int64(n)
	}
	return n, e
}
func (f *powerFile) Sync() error {
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	if f.fs.lost {
		return ErrPowerLoss
	}
	if h := f.fs.hold; h != nil && f.wal && f.state != nil && f.state.size > f.state.stable {
		if !h.fired {
			h.fired = true
			h.pending <- f.state.size - f.state.stable
		}
		f.fs.mu.Unlock()
		<-h.release
		f.fs.mu.Lock()
		if f.fs.lost {
			return ErrPowerLoss
		}
	}
	if e := f.File.Sync(); e != nil {
		return e
	}
	if f.state != nil {
		f.state.stable = f.state.size
	}
	return nil
}
func (f *powerFile) Truncate(n int64) error {
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	if f.fs.lost {
		return ErrPowerLoss
	}
	if e := f.File.Truncate(n); e != nil {
		return e
	}
	if f.state != nil {
		f.state.size = n
		f.state.stable = min(f.state.stable, n)
	}
	return nil
}

// Cut is an exclusive barrier. No writes or syncs can escape it. Truncating
// the underlying files (including closed segments) precedes process exit.
func (p *PowerFS) Cut() (int64, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.lost {
		return 0, ErrPowerLoss
	}
	p.lost = true
	if p.hold != nil {
		close(p.hold.release)
		p.hold = nil
	}
	var lost int64
	var errs error
	for name, l := range p.paths {
		if l.size <= l.stable {
			continue
		}
		f, e := p.base.Open(name)
		if e != nil {
			errs = errors.Join(errs, e)
			continue
		}
		e = f.Truncate(l.stable)
		if e == nil {
			lost += l.size - l.stable
			l.size = l.stable
			e = f.Sync()
		}
		errs = errors.Join(errs, e, f.Close())
	}
	return lost, errs
}

type walHold struct {
	pending chan int64
	release chan struct{}
	fired   bool
}

// HoldNextWAL parks an actual dirty WAL sync before it reaches the device.
// This lets a process test select a power cut between Write and Sync. The
// caller must either cut power or release the barrier. It never adds data.
func (p *PowerFS) HoldNextWAL() (<-chan int64, func(), error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.lost {
		return nil, nil, ErrPowerLoss
	}
	if p.hold != nil {
		return nil, nil, errors.New("WAL sync already armed")
	}
	h := &walHold{pending: make(chan int64, 1), release: make(chan struct{})}
	p.hold = h
	release := func() {
		p.mu.Lock()
		defer p.mu.Unlock()
		if p.hold == h {
			p.hold = nil
			close(h.release)
		}
	}
	return h.pending, release, nil
}

package engine

import (
	"strings"
	"sync/atomic"

	"github.com/simon-jd/tidemark/engine/manifest"
	"github.com/simon-jd/tidemark/engine/sstable"
	"github.com/simon-jd/tidemark/vfs"
)

// Stats counts user-space I/O issued to the VFS since Open. BlockReads
// excludes cache hits and index/filter metadata. Stats are cumulative.
type Stats struct {
	Sequence, DurableSequence                       uint64
	BytesWritten, WALBytes, SSTBytes, ManifestBytes uint64
	BlockReads, CacheHits, SequentialCalls          uint64
	Flushes, Compactions                            uint64
	Pending                                         int
	Files                                           [manifest.Levels]int
	LevelBytes                                      [manifest.Levels]int64
}

type counters struct {
	wal, sst, manifest   atomic.Uint64
	reads                sstable.Metrics
	flushes, compactions uint64
}

type measuredFS struct {
	vfs.FS
	c *counters
}
type countedFile struct {
	vfs.File
	bytes *atomic.Uint64
}

func (f countedFile) Write(b []byte) (int, error) {
	n, err := f.File.Write(b)
	f.bytes.Add(uint64(n))
	return n, err
}
func (f measuredFS) wrap(fd vfs.File, name string, err error) (vfs.File, error) {
	if err != nil {
		return nil, err
	}
	counter := &f.c.manifest
	if strings.HasSuffix(name, ".wal") {
		counter = &f.c.wal
	}
	if strings.HasSuffix(name, ".sst") {
		counter = &f.c.sst
	}
	return countedFile{fd, counter}, nil
}
func (f measuredFS) Create(name string) (vfs.File, error) {
	fd, e := f.FS.Create(name)
	return f.wrap(fd, name, e)
}
func (f measuredFS) Open(name string) (vfs.File, error) {
	fd, e := f.FS.Open(name)
	return f.wrap(fd, name, e)
}

func (d *DB) Stats() Stats {
	d.mu.RLock()
	defer d.mu.RUnlock()
	c := &d.counts
	s := Stats{
		Sequence: d.seq, DurableSequence: d.version.Durable,
		WALBytes: c.wal.Load(), SSTBytes: c.sst.Load(), ManifestBytes: c.manifest.Load(),
		BlockReads: c.reads.BlockReads.Load(), CacheHits: c.reads.CacheHits.Load(),
		SequentialCalls: c.reads.SequentialCalls.Load(),
		Flushes:         c.flushes, Compactions: c.compactions, Pending: len(d.pending),
	}
	s.BytesWritten = s.WALBytes + s.SSTBytes + s.ManifestBytes
	for i, files := range d.version.Levels {
		s.Files[i] = len(files)
		for _, f := range files {
			s.LevelBytes[i] += f.Size
		}
	}
	return s
}

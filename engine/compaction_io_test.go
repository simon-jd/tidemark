package engine

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"testing"

	"github.com/simon-jd/tidemark/vfs"
)

type tornReadFS struct {
	vfs.FS
	remaining int
}
type tornReadFile struct {
	vfs.File
	owner *tornReadFS
}

func (f *tornReadFS) Open(name string) (vfs.File, error) {
	file, err := f.FS.Open(name)
	if err != nil || filepath.Ext(name) != ".sst" {
		return file, err
	}
	return &tornReadFile{file, f}, nil
}
func (f *tornReadFile) ReadAt(p []byte, off int64) (int, error) {
	if f.owner.remaining > 0 {
		f.owner.remaining--
		if f.owner.remaining == 0 {
			// The unread suffix may still contain valid blocks from a previous
			// window. Return a broken ReaderAt response to test fail-stop behavior.
			return f.File.ReadAt(p[:len(p)/2], off)
		}
	}
	return f.File.ReadAt(p, off)
}

func TestPartialCompactionReadCannotPublish(t *testing.T) {
	mem := vfs.NewMem()
	fs := &tornReadFS{FS: mem}
	jobs := new(ManualScheduler)
	opts := Options{MemtableBytes: 1, L0Trigger: 2, Scheduler: jobs}
	db := open(t, fs, opts)
	const rows = 256
	for pass := range 2 {
		var batch Batch
		for i := range rows {
			key := []byte(fmt.Sprintf("order/%04d", i))
			if pass == 1 && i%3 == 0 {
				batch.Delete(key)
				continue
			}
			batch.Set(key, bytes.Repeat([]byte{byte(pass), byte(i)}, 2040))
		}
		check(t, db.Apply(&batch))
		if !jobs.Step() {
			t.Fatal("missing flush")
		}
	}
	before := db.Stats()
	if before.Files[0] != 2 || before.DurableSequence != 2*rows {
		t.Fatal(before)
	}
	// The initial two reads enter the merge. The third refills one window.
	fs.remaining = 3
	if !jobs.Step() || !errors.Is(db.Err(), io.ErrUnexpectedEOF) {
		t.Fatalf("read failure lost: %v", db.Err())
	}
	if d := db.Stats(); d.Files != before.Files || d.DurableSequence != before.DurableSequence || d.Compactions != 0 {
		t.Fatal(d)
	}
	var rejected Batch
	rejected.Set([]byte("later"), []byte("new"))
	if err := db.Apply(&rejected); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("accepted new writes after read failure: %v", err)
	}
	mem.Crash()
	jobs = new(ManualScheduler)
	opts.Scheduler = jobs
	db = open(t, mem, opts)
	defer db.Close()
	for pass := range 2 {
		if pass == 1 {
			jobs.Drain()
			check(t, db.Err())
		}
		expect(t, db, "later", "", false)
		for i := range rows {
			var want []byte
			if i%3 != 0 {
				want = bytes.Repeat([]byte{1, byte(i)}, 2040)
			}
			expect(t, db, fmt.Sprintf("order/%04d", i), string(want), i%3 != 0)
		}
	}
}

package manifest

import (
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"

	"github.com/simon-jd/tidemark/engine/internal/record"
	"github.com/simon-jd/tidemark/vfs"
)

type Log struct {
	fs           vfs.FS
	dir          string
	id           uint64
	fd           vfs.File
	edits, limit int
}

func Open(f vfs.FS, dir string, limit int) (*Log, Version, error) {
	if limit <= 0 {
		limit = 128
	}
	id, err := loadCurrent(f, dir)
	if err != nil {
		return nil, Version{}, err
	}
	l := &Log{fs: f, dir: dir, id: id, limit: limit}
	var v Version
	if id == 0 {
		if err = l.rewrite(v); err != nil {
			return nil, Version{}, err
		}
		return l, v, nil
	}
	l.fd, err = f.Open(filepath.Join(dir, l.Name()))
	if err != nil {
		return nil, Version{}, err
	}
	err = record.Replay(l.fd, true, func(data []byte) error {
		var e Edit
		if err := json.Unmarshal(data, &e); err != nil {
			return err
		}
		next, err := v.With(e)
		if err != nil {
			return err
		}
		v = next
		l.edits++
		return nil
	})
	if err == nil && l.edits == 0 {
		err = errors.New("missing initial version")
	}
	if err != nil {
		l.fd.Close()
		return nil, Version{}, fmt.Errorf("%s: %w", l.Name(), err)
	}
	return l, v, nil
}
func (l *Log) Name() string { return name(l.id) }
func (l *Log) Close() error { return l.fd.Close() }

func write(fd vfs.File, e Edit) error {
	b, err := json.Marshal(e)
	if err != nil {
		return err
	}
	return record.Sync(fd, append(record.Buffer(len(b)), b...))
}

// rewrite publishes a complete image, then retires the previously named
// log. Before the directory sync either CURRENT may survive a crash.
func (l *Log) rewrite(next Version) error {
	id := l.id + 1
	fd, err := l.fs.Create(filepath.Join(l.dir, name(id)))
	if err != nil {
		return err
	}
	if err = write(fd, next.Snapshot()); err == nil {
		err = vfs.SyncDir(l.fs, l.dir)
	}
	if err == nil {
		err = setCurrent(l.fs, l.dir, id)
	}
	if err != nil {
		fd.Close()
		return err
	}
	old, previous := l.fd, l.Name()
	l.fd, l.id, l.edits = fd, id, 1
	if old != nil {
		if err = old.Close(); err != nil {
			return err
		}
		if err = l.fs.Remove(filepath.Join(l.dir, previous)); err != nil {
			return err
		}
	}
	return nil
}

// Append synchronizes a validated edit. next is its materialized version
// and is used only when rotating to a fresh log.
func (l *Log) Append(e Edit, next Version) error {
	if l.edits >= l.limit {
		return l.rewrite(next)
	}
	if err := write(l.fd, e); err != nil {
		return err
	}
	l.edits++
	return nil
}

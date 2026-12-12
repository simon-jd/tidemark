package manifest

import (
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/simon-jd/tidemark/vfs"
)

const prefix = "MANIFEST-"

func name(n uint64) string { return fmt.Sprintf("%s%020d", prefix, n) }

func loadCurrent(f vfs.FS, dir string) (uint64, error) {
	data, err := vfs.ReadFile(f, filepath.Join(dir, "CURRENT"))
	if errors.Is(err, fs.ErrNotExist) {
		// An unfinished checkpoint may contain tables with no manifest yet.
		// Never initialize over it and quietly remove those files.
		names, e := f.List(dir)
		if e != nil {
			return 0, e
		}
		for _, p := range names {
			if strings.HasSuffix(p, ".sst") || strings.HasSuffix(p, ".wal") {
				return 0, errors.New("missing CURRENT in populated directory")
			}
		}
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	s := strings.TrimSuffix(string(data), "\n")
	id, err := strconv.ParseUint(strings.TrimPrefix(s, prefix), 10, 64)
	if err != nil || id == 0 || s != name(id) {
		return 0, errors.New("malformed CURRENT")
	}
	return id, nil
}
func setCurrent(f vfs.FS, dir string, id uint64) error {
	return vfs.AtomicWrite(f, filepath.Join(dir, "CURRENT"), []byte(name(id)+"\n"))
}

// Copy creates an independent manifest. Destination table links and the
// copied manifest must be durable before its CURRENT becomes visible.
func (l *Log) Copy(dst string) error {
	b, err := vfs.ReadFile(l.fs, filepath.Join(l.dir, l.Name()))
	if err != nil {
		return err
	}
	if err = vfs.WriteFile(l.fs, filepath.Join(dst, l.Name()), b); err != nil {
		return err
	}
	if err = vfs.SyncDir(l.fs, dst); err != nil {
		return err
	}
	return setCurrent(l.fs, dst, l.id)
}

package raftlog

import (
	"errors"
	"fmt"
	"hash/crc32"
	"io/fs"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"github.com/simon-jd/tidemark/raft"
	"github.com/simon-jd/tidemark/vfs"
)

func (l *Log) recover() error {
	names, e := l.fs.List(l.dir)
	if e != nil {
		return e
	}
	slices.Sort(names)
	b, e := vfs.ReadFile(l.fs, filepath.Join(l.dir, "HARD"))
	if errors.Is(e, fs.ErrNotExist) {
		for _, name := range names {
			if strings.HasSuffix(name, ".wal") {
				return fmt.Errorf("%w: missing hard state", ErrCorrupt)
			}
		}
		return l.publish(metadata{Generation: 1, First: 1})
	}
	if e != nil {
		return e
	}
	l.meta, e = decodeMetadata(b)
	if e != nil {
		return e
	}
	var garbage []segment
	for _, name := range names {
		if !strings.HasSuffix(name, ".wal") {
			continue
		}
		if len(name) != 45 || name[20] != '-' {
			return fmt.Errorf("%w: bad segment name %q", ErrCorrupt, name)
		}
		gen, eg := strconv.ParseUint(name[:20], 10, 64)
		number, en := strconv.ParseUint(name[21:41], 10, 64)
		if eg != nil || en != nil || gen == 0 || number == 0 {
			return fmt.Errorf("%w: bad segment name %q", ErrCorrupt, name)
		}
		seg := segment{path: filepath.Join(l.dir, name)}
		if gen != l.meta.Generation || number < l.meta.First {
			garbage = append(garbage, seg)
			continue
		}
		if number != l.meta.First+uint64(len(l.segments)) {
			return fmt.Errorf("%w: missing segment before %s", ErrCorrupt, name)
		}
		l.segments = append(l.segments, seg)
	}
	for i := range l.segments {
		if e := l.scan(&l.segments[i], i == len(l.segments)-1); e != nil {
			return e
		}
	}
	if l.last() < l.meta.Hard.Commit {
		return fmt.Errorf("%w: last index %d precedes durable commit %d", ErrCorrupt, l.last(), l.meta.Hard.Commit)
	}
	return l.remove(garbage)
}
func (l *Log) scan(seg *segment, tail bool) error {
	b, e := vfs.ReadFile(l.fs, seg.path)
	if e != nil {
		return e
	}
	pos := 0
	for len(b)-pos >= headerSize {
		length := int(le.Uint32(b[pos:]))
		checksum := le.Uint32(b[pos+4:])
		start := pos + headerSize
		if length < entryHeader || length > entryHeader+maxPayload || length > len(b)-start {
			break
		}
		end := start + length
		data := b[start:end:end]
		if crc32.Checksum(data, castagnoli) != checksum {
			break
		}
		if data[0] != recordEntry {
			return fmt.Errorf("%w: unknown record at %s+%d", ErrCorrupt, seg.path, pos)
		}
		e := raft.Entry{Index: le.Uint64(data[1:]), Term: le.Uint64(data[9:]), Kind: raft.EntryKind(data[17])}
		if length > entryHeader {
			e.Data = data[entryHeader:]
		}
		if e.Index == 0 || e.Term == 0 || e.Term > l.meta.Hard.Term || e.Kind > raft.EntryConfig {
			return fmt.Errorf("%w: invalid record at %s+%d", ErrCorrupt, seg.path, pos)
		}
		if e.Index <= l.meta.Snapshot.Index {
			// A later replacement of the compacted prefix invalidates all older
			// records extending beyond it, including those in a previous segment.
			l.entries = nil
		} else {
			keep := e.Index - l.meta.Snapshot.Index - 1
			if keep > uint64(len(l.entries)) {
				return fmt.Errorf("%w: gap before index %d", ErrCorrupt, e.Index)
			}
			clear(l.entries[keep:])
			l.entries = append(l.entries[:keep], e)
		}
		seg.maxIndex = max(seg.maxIndex, e.Index)
		pos = end
	}
	if !tail && pos != len(b) {
		return fmt.Errorf("%w: non-final segment %s at offset %d", ErrCorrupt, seg.path, pos)
	}
	seg.size = int64(pos)
	if tail {
		l.active, e = l.fs.Open(seg.path)
		if e != nil {
			return e
		}
		if pos != len(b) {
			if e := l.active.Truncate(seg.size); e != nil {
				return e
			}
			if e := l.active.Sync(); e != nil {
				return e
			}
		}
	}
	return nil
}

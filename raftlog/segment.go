package raftlog

import (
	"fmt"
	"hash/crc32"
	"io"
	"path/filepath"

	"github.com/simon-jd/tidemark/raft"
	"github.com/simon-jd/tidemark/vfs"
)

const (
	// Frame: uint32 len | uint32 crc32c | type | index | term | kind | data.
	// Length and checksum both cover the type byte and the complete payload.
	headerSize  = 8
	entryHeader = 1 + 8 + 8 + 1
	recordEntry = 1
	maxPayload  = 64 << 20
)

type segment struct {
	path     string
	size     int64
	maxIndex uint64
}

func segmentName(generation, number uint64) string {
	return fmt.Sprintf("%020d-%020d.wal", generation, number)
}
func (l *Log) createSegment() error {
	if e := l.closeActive(); e != nil {
		return e
	}
	path := filepath.Join(l.dir, segmentName(l.meta.Generation, l.meta.First+uint64(len(l.segments))))
	fd, e := l.fs.Create(path)
	if e != nil {
		return e
	}
	l.active = fd
	l.segments = append(l.segments, segment{path: path})
	return nil
}
func recordSize(e raft.Entry) int { return headerSize + entryHeader + len(e.Data) }
func appendRecord(buf []byte, e raft.Entry) []byte {
	start := len(buf)
	buf = le.AppendUint32(buf, uint32(entryHeader+len(e.Data)))
	buf = le.AppendUint32(buf, 0)
	buf = append(buf, recordEntry)
	buf = le.AppendUint64(buf, e.Index)
	buf = le.AppendUint64(buf, e.Term)
	buf = append(buf, byte(e.Kind))
	buf = append(buf, e.Data...)
	le.PutUint32(buf[start+4:], crc32.Checksum(buf[start+headerSize:], castagnoli))
	return buf
}
func (l *Log) writeEntries(entries []raft.Entry) error {
	for len(entries) > 0 {
		newFile := l.active == nil || l.segments[len(l.segments)-1].size+int64(recordSize(entries[0])) > l.target
		if newFile {
			if e := l.createSegment(); e != nil {
				return e
			}
		}
		seg := &l.segments[len(l.segments)-1]
		count, size := 0, 0
		for _, e := range entries {
			next := size + recordSize(e)
			// Never split a single record even with a small test segment.
			if count > 0 && seg.size+int64(next) > l.target {
				break
			}
			count++
			size = next
		}
		b := make([]byte, 0, size)
		for _, e := range entries[:count] {
			b = appendRecord(b, e)
			seg.maxIndex = max(seg.maxIndex, e.Index)
		}
		n, e := l.active.Write(b)
		if e != nil {
			return e
		}
		if n != len(b) {
			return io.ErrShortWrite
		}
		if e := l.active.Sync(); e != nil {
			return e
		}
		if newFile {
			if e := vfs.SyncDir(l.fs, l.dir); e != nil {
				return e
			}
		}
		seg.size += int64(n)
		entries = entries[count:]
	}
	return nil
}

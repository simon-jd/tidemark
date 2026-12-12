package raftlog

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"hash"
	"hash/crc32"
	"io"
	"math"
	"path/filepath"
	"slices"
	"strings"
	"unicode/utf8"

	pb "github.com/simon-jd/tidemark/proto/tidemark/v1"
	"github.com/simon-jd/tidemark/raft"
	"github.com/simon-jd/tidemark/vfs"
	"google.golang.org/protobuf/proto"
)

// ChunkBytes bounds transfer memory independently of checkpoint size.
const ChunkBytes = 256 << 10
const maxFiles = 1 << 20

func validHeader(m raft.Message) bool {
	s := m.Snapshot
	return m.Type == raft.MsgSnap && m.From != 0 && m.To != 0 && m.From != m.To && s != nil &&
		s.Index > 0 && s.Term > 0 && s.Term <= m.Term && (m.Index == 0 || m.Index == s.Index) && (m.LogTerm == 0 || m.LogTerm == s.Term) && len(m.Entries) == 0
}
func validName(s string) bool {
	return s != "" && s != "." && s != ".." && len(s) <= 255 && utf8.ValidString(s) && !strings.ContainsAny(s, "/\\\x00")
}

// Authenticate the logical checkpoint, including metadata, file boundaries
// and filenames, so even reordering whole CRC-valid files is detected.
func beginDigest(header *pb.SnapshotChunk) (hash.Hash, error) {
	b, e := (proto.MarshalOptions{Deterministic: true}).Marshal(header)
	if e != nil {
		return nil, e
	}
	h := sha256.New()
	h.Write(le.AppendUint64(nil, uint64(len(b))))
	h.Write(b)
	return h, nil
}
func beginFile(h hash.Hash, name string, size uint64) {
	h.Write(le.AppendUint64(nil, uint64(len(name))))
	h.Write([]byte(name))
	h.Write(le.AppendUint64(nil, size))
}

// SendSnapshot streams a flat, immutable checkpoint directory and reports
// file payload bytes. The caller pins this directory for the transfer.
func SendSnapshot(f vfs.FS, dir string, m raft.Message, send func(*pb.SnapshotChunk) error) (uint64, error) {
	if !validHeader(m) {
		return 0, raft.ErrInvalidMessage
	}
	names, e := f.List(dir)
	if e != nil {
		return 0, e
	}
	if len(names) == 0 || len(names) > maxFiles {
		return 0, fmt.Errorf("%w: invalid file count", ErrInvalid)
	}
	slices.Sort(names)
	header := &pb.SnapshotChunk{Header: m.Proto(), FileCount: uint32(len(names))}
	h, e := beginDigest(header)
	if e != nil {
		return 0, e
	}
	if e = send(header); e != nil {
		return 0, e
	}
	var sent uint64
	for _, name := range names {
		if !validName(name) {
			return sent, fmt.Errorf("%w: invalid filename", ErrInvalid)
		}
		fd, e := f.Open(filepath.Join(dir, name))
		if e != nil {
			return sent, e
		}
		e = sendFile(fd, name, h, send, &sent)
		closeErr := fd.Close()
		if e != nil {
			return sent, e
		}
		if closeErr != nil {
			return sent, closeErr
		}
	}
	return sent, send(&pb.SnapshotChunk{Sha256: h.Sum(nil)})
}
func sendFile(fd vfs.File, name string, h hash.Hash, send func(*pb.SnapshotChunk) error, sent *uint64) error {
	size, e := fd.Size()
	if e != nil {
		return e
	}
	if size < 0 {
		return ErrInvalid
	}
	beginFile(h, name, uint64(size))
	for offset := int64(0); ; {
		data := make([]byte, min(int64(ChunkBytes), size-offset))
		if len(data) > 0 {
			n, e := fd.ReadAt(data, offset)
			if e != nil {
				return e
			}
			if n != len(data) {
				return io.ErrUnexpectedEOF
			}
		}
		h.Write(data)
		c := &pb.SnapshotChunk{Name: name, Size: uint64(size), Offset: uint64(offset), Data: data, Crc32C: crc32.Checksum(data, castagnoli)}
		if e := send(c); e != nil {
			return e
		}
		*sent += uint64(len(data))
		offset += int64(len(data))
		if offset == size {
			return nil
		}
	}
}

type receiver struct {
	fs    vfs.FS
	dir   string
	recv  func() (*pb.SnapshotChunk, error)
	hash  hash.Hash
	files []string
	bytes uint64
}

func (r *receiver) next() (*pb.SnapshotChunk, error) {
	c, e := r.recv()
	if e == io.EOF {
		return nil, io.ErrUnexpectedEOF
	}
	if e == nil && c == nil {
		return nil, fmt.Errorf("%w: empty snapshot frame", ErrCorrupt)
	}
	return c, e
}
func (r *receiver) file(previous string) (string, error) {
	c, e := r.next()
	if e != nil {
		return "", e
	}
	name, size := c.Name, c.Size
	if !validName(name) || name <= previous || size > math.MaxInt64 {
		return "", fmt.Errorf("%w: invalid checkpoint file or ordering", ErrCorrupt)
	}
	beginFile(r.hash, name, size)
	path := filepath.Join(r.dir, name)
	fd, e := r.fs.Create(path)
	if e != nil {
		return "", e
	}
	r.files = append(r.files, path)
	defer func() {
		if fd != nil {
			fd.Close()
		}
	}()
	var offset uint64
	for {
		length := uint64(len(c.Data))
		if c.Header != nil || c.FileCount != 0 || len(c.Sha256) > 0 || c.Name != name || c.Size != size || c.Offset != offset ||
			length > ChunkBytes || length > size-offset || length == 0 && size != 0 || c.Crc32C != crc32.Checksum(c.Data, castagnoli) {
			return "", fmt.Errorf("%w: bad snapshot chunk for %s at byte %d", ErrCorrupt, name, offset)
		}
		n, e := fd.Write(c.Data)
		if e != nil {
			return "", e
		}
		if n != len(c.Data) {
			return "", io.ErrShortWrite
		}
		r.hash.Write(c.Data)
		offset += length
		r.bytes += length
		if offset == size {
			break
		}
		c, e = r.next()
		if e != nil {
			return "", e
		}
	}
	if e := fd.Sync(); e != nil {
		return "", e
	}
	e = fd.Close()
	fd = nil
	return name, e
}

// ReceiveSnapshot writes only inside an empty staging directory. A failed
// transfer is discarded and starts at offset zero on retry. The caller may
// pass the resulting message to Node.Step only after successful verification.
func ReceiveSnapshot(f vfs.FS, dir string, recv func() (*pb.SnapshotChunk, error)) (raft.Message, uint64, error) {
	r := receiver{fs: f, dir: dir, recv: recv}
	m, e := r.receive()
	if e != nil {
		// If the disk itself failed, abandon staging and let the next process
		// discard it. A stream failure on a healthy disk can retry immediately.
		for _, path := range r.files {
			_ = f.Remove(path)
		}
		if len(r.files) > 0 {
			_ = vfs.SyncDir(f, dir)
		}
		return raft.Message{}, r.bytes, e
	}
	return m, r.bytes, nil
}
func (r *receiver) receive() (raft.Message, error) {
	empty := raft.Message{}
	header, e := r.next()
	if e != nil {
		return empty, e
	}
	m := raft.FromProto(header.Header)
	if !validHeader(m) || header.FileCount == 0 || header.FileCount > maxFiles || header.Name != "" || header.Offset != 0 || header.Size != 0 || len(header.Data) != 0 || header.Crc32C != 0 || len(header.Sha256) != 0 {
		return empty, fmt.Errorf("%w: malformed snapshot header", ErrCorrupt)
	}
	r.hash, e = beginDigest(header)
	if e != nil {
		return empty, e
	}
	if e := r.fs.MkdirAll(r.dir); e != nil {
		return empty, e
	}
	names, e := r.fs.List(r.dir)
	if e != nil {
		return empty, e
	}
	if len(names) != 0 {
		return empty, fmt.Errorf("%w: checkpoint staging directory is not empty", ErrInvalid)
	}
	var previous string
	for range header.FileCount {
		previous, e = r.file(previous)
		if e != nil {
			return empty, e
		}
	}
	c, e := r.next()
	if e != nil {
		return empty, e
	}
	if c.Header != nil || c.Name != "" || c.Offset != 0 || c.Size != 0 || c.FileCount != 0 || len(c.Data) != 0 || c.Crc32C != 0 || !bytes.Equal(c.Sha256, r.hash.Sum(nil)) {
		return empty, fmt.Errorf("%w: checkpoint SHA-256 or trailer", ErrCorrupt)
	}
	if _, e := r.recv(); e != io.EOF {
		if e != nil {
			return empty, e
		}
		return empty, fmt.Errorf("%w: data after snapshot trailer", ErrCorrupt)
	}
	if e := vfs.SyncDir(r.fs, r.dir); e != nil {
		return empty, e
	}
	return m, nil
}

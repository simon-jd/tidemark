// Package sstable stores sorted, immutable internal keys in checksummed
// prefix-compressed blocks with a sparse index and one Bloom filter per file.
package sstable

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"

	"github.com/simon-jd/tidemark/engine/internal/ikey"
	"github.com/simon-jd/tidemark/vfs"
)

// Writer does not own the file. The caller closes or reuses it after Finish.
type Writer struct {
	file        vfs.File
	out         *bufio.Writer
	block       blockBuilder
	hashes      []uint64
	index, last []byte
	offset      int64
	blocks      uint32
	finished    bool
}

func NewWriter(fd vfs.File) *Writer { return &Writer{file: fd, out: bufio.NewWriterSize(fd, 64<<10)} }

func (w *Writer) writeBlock(buf []byte) error {
	if len(buf) > maxBlock {
		return errors.New("SST block too large")
	}
	if _, err := w.out.Write(buf); err != nil {
		return err
	}
	var c [4]byte
	binary.LittleEndian.PutUint32(c[:], crc32.Checksum(buf, crcTable))
	if _, err := w.out.Write(c[:]); err != nil {
		return err
	}
	w.offset += int64(len(buf) + checksumSize)
	return nil
}
func (w *Writer) flush() error {
	if w.block.count == 0 {
		return nil
	}
	if err := w.writeBlock(w.block.finish()); err != nil {
		return err
	}
	w.blocks++
	w.index = binary.LittleEndian.AppendUint32(w.index, uint32(len(w.last)))
	w.index = append(w.index, w.last...)
	w.index = binary.LittleEndian.AppendUint64(w.index, uint64(w.offset))
	return nil
}

// Add requires strictly increasing internal keys. A value larger than the
// target block size occupies one block of its own.
func (w *Writer) Add(k, v []byte) error {
	if w.finished || !ikey.Valid(k) || (len(w.last) > 0 && ikey.Compare(w.last, k) >= 0) {
		return errors.New("invalid or unordered SST key")
	}
	if len(k)+len(v)+64 > maxBlock {
		return errors.New("SST entry too large")
	}
	if w.block.count != 0 && w.block.size()+len(k)+len(v)+19 > blockSize {
		if err := w.flush(); err != nil {
			return err
		}
	}
	w.block.add(w.last, k, v)
	if w.last == nil || !bytes.Equal(ikey.User(w.last), ikey.User(k)) {
		w.hashes = append(w.hashes, hashKey(ikey.User(k)))
	}
	w.last = append(w.last[:0], k...)
	return nil
}

// Size estimates the final size during construction and is exact after Finish.
func (w *Writer) Size() int64 {
	if w.finished {
		return w.offset
	}
	return w.offset + int64(w.block.size()+len(w.index)+len(w.hashes)*10/8+footerSize)
}

func (w *Writer) Finish() error {
	if w.finished || len(w.last) == 0 {
		return errors.New("cannot finish empty or completed SST")
	}
	w.finished = true
	if err := w.flush(); err != nil {
		return err
	}
	f := footer{blocks: w.blocks, indexStart: w.offset}
	if err := w.writeBlock(w.index); err != nil {
		return err
	}
	f.filterStart = w.offset
	if err := w.writeBlock(makeFilter(w.hashes)); err != nil {
		return err
	}
	f.end = w.offset
	if _, err := w.out.Write(f.encode()); err != nil {
		return err
	}
	w.offset += footerSize
	if err := w.out.Flush(); err != nil {
		return err
	}
	return w.file.Sync()
}

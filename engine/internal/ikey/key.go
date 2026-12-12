// Package ikey defines the on-disk and in-memory sort order. A user key
// sorts ascending, followed by all its versions in descending order.
package ikey

import (
	"bytes"
	"cmp"
	"encoding/binary"
)

const (
	Delete byte   = 0
	Set    byte   = 1
	MaxSeq uint64 = (1 << 56) - 1
	suffix        = 8
)

// Encode appends a 56-bit sequence and an 8-bit kind to an owned copy.
func Encode(user []byte, seq uint64, kind byte) []byte {
	if seq > MaxSeq {
		panic("sequence overflow")
	}
	k := make([]byte, len(user)+suffix)
	copy(k, user)
	binary.BigEndian.PutUint64(k[len(user):], seq<<8|uint64(kind))
	return k
}

func User(k []byte) []byte { return k[:len(k)-suffix] }
func tag(k []byte) uint64  { return binary.BigEndian.Uint64(k[len(k)-suffix:]) }
func Seq(k []byte) uint64  { return tag(k) >> 8 }
func Kind(k []byte) byte   { return k[len(k)-1] }
func Valid(k []byte) bool  { return len(k) >= suffix && Seq(k) > 0 && Kind(k) <= Set }

// Seek yields a lower bound, sorting before both kinds at seq.
func Seek(user []byte, seq uint64) []byte { return Encode(user, seq, 0xff) }
func Compare(a, b []byte) int {
	if d := bytes.Compare(User(a), User(b)); d != 0 {
		return d
	}
	return cmp.Compare(tag(b), tag(a))
}

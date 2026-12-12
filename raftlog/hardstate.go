// Package raftlog persists the durable portion of raft.Ready. A Log has one
// owner and is not safe for concurrent writes. Reopen after any I/O error.
package raftlog

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"path/filepath"
	"slices"

	"github.com/simon-jd/tidemark/raft"
	"github.com/simon-jd/tidemark/vfs"
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)
var le = binary.LittleEndian

const magic = "TMHARD01"

// Publish all metadata through a single fsync + rename + directory fsync.
// Generation switches the entire log on an incoming checkpoint. First
// selects the oldest retained segment after local log compaction.
type metadata struct {
	Hard              raft.HardState
	Snapshot          raft.Snapshot
	Generation, First uint64
}

func cloneSnapshot(s raft.Snapshot) raft.Snapshot {
	s.Voters = slices.Clone(s.Voters)
	s.Learners = slices.Clone(s.Learners)
	return s
}
func (m metadata) encode() []byte {
	s := m.Snapshot
	b := make([]byte, 0, 76+8*(len(s.Voters)+len(s.Learners)))
	b = append(b, magic...)
	for _, v := range []uint64{m.Hard.Term, m.Hard.Vote, m.Hard.Commit, s.Index, s.Term, m.Generation, m.First} {
		b = le.AppendUint64(b, v)
	}
	b = le.AppendUint32(b, uint32(len(s.Voters)))
	b = le.AppendUint32(b, uint32(len(s.Learners)))
	for _, v := range s.Voters {
		b = le.AppendUint64(b, v)
	}
	for _, v := range s.Learners {
		b = le.AppendUint64(b, v)
	}
	return le.AppendUint32(b, crc32.Checksum(b, castagnoli))
}
func decodeMetadata(b []byte) (metadata, error) {
	var m metadata
	if len(b) < 76 || string(b[:8]) != magic || crc32.Checksum(b[:len(b)-4], castagnoli) != le.Uint32(b[len(b)-4:]) {
		return m, fmt.Errorf("%w: hard state checksum or magic", ErrCorrupt)
	}
	m.Hard = raft.HardState{Term: le.Uint64(b[8:]), Vote: le.Uint64(b[16:]), Commit: le.Uint64(b[24:])}
	m.Snapshot = raft.Snapshot{Index: le.Uint64(b[32:]), Term: le.Uint64(b[40:])}
	m.Generation, m.First = le.Uint64(b[48:]), le.Uint64(b[56:])
	nv, nl := uint64(le.Uint32(b[64:])), uint64(le.Uint32(b[68:]))
	if m.Generation == 0 || m.First == 0 || m.Snapshot.Index > m.Hard.Commit || m.Snapshot.Term > m.Hard.Term ||
		(m.Snapshot.Index == 0) != (m.Snapshot.Term == 0) || m.Hard.Term == 0 && m.Hard.Vote != 0 || 76+8*(nv+nl) != uint64(len(b)) {
		return m, fmt.Errorf("%w: malformed hard state", ErrCorrupt)
	}
	b = b[72:]
	for range nv {
		m.Snapshot.Voters = append(m.Snapshot.Voters, le.Uint64(b))
		b = b[8:]
	}
	for range nl {
		m.Snapshot.Learners = append(m.Snapshot.Learners, le.Uint64(b))
		b = b[8:]
	}
	return m, nil
}
func (l *Log) publish(m metadata) error {
	if e := vfs.AtomicWrite(l.fs, filepath.Join(l.dir, "HARD"), m.encode()); e != nil {
		return e
	}
	l.meta = m
	return nil
}

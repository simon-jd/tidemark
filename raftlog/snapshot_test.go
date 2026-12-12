package raftlog

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"reflect"
	"testing"

	pb "github.com/simon-jd/tidemark/proto/tidemark/v1"
	"github.com/simon-jd/tidemark/raft"
	"github.com/simon-jd/tidemark/vfs"
	"google.golang.org/protobuf/proto"
)

func stream(chunks []*pb.SnapshotChunk) func() (*pb.SnapshotChunk, error) {
	i := 0
	return func() (*pb.SnapshotChunk, error) {
		if i == len(chunks) {
			return nil, io.EOF
		}
		c := chunks[i]
		i++
		return c, nil
	}
}
func TestChunkIntegrityRetryAndDurability(t *testing.T) {
	src := vfs.NewMem()
	check(t, src.MkdirAll("checkpoint"))
	files := map[string][]byte{"CURRENT": []byte("MANIFEST-1"), "MANIFEST-1": []byte("000123.sst"), "000123.sst": bytes.Repeat([]byte{1, 2, 3, 4}, ChunkBytes+5), "empty": {}}
	var size uint64
	for n, b := range files {
		check(t, vfs.WriteFile(src, filepath.Join("checkpoint", n), b))
		size += uint64(len(b))
	}
	msg := raft.Message{Type: raft.MsgSnap, From: 1, To: 2, Term: 9, Index: 42, Snapshot: &raft.Snapshot{Index: 42, Term: 8, Voters: []uint64{1, 2, 3}}}
	var chunks []*pb.SnapshotChunk
	sent, e := SendSnapshot(src, "checkpoint", msg, func(c *pb.SnapshotChunk) error {
		if len(c.Data) > ChunkBytes {
			t.Fatal("unbounded chunk")
		}
		chunks = append(chunks, proto.Clone(c).(*pb.SnapshotChunk))
		return nil
	})
	check(t, e)
	if sent != size || len(chunks) < 9 {
		t.Fatalf("bad stream %d %d", sent, len(chunks))
	}
	for _, damage := range []string{"crc", "sha", "offset", "path", "length", "header", "eof", "trailer"} {
		t.Run(damage, func(t *testing.T) {
			bad := make([]*pb.SnapshotChunk, len(chunks))
			for i, c := range chunks {
				bad[i] = proto.Clone(c).(*pb.SnapshotChunk)
			}
			switch damage {
			case "crc":
				bad[2].Data[7] ^= 1
			case "sha":
				bad[len(bad)-1].Sha256[7] ^= 1
			case "offset":
				bad[2].Offset--
			case "path":
				bad[1].Name = "../escaped"
			case "length":
				bad[2].Size++
			case "header":
				bad[0].Header.From = 3
			case "eof":
				bad = bad[:len(bad)-1]
			case "trailer":
				bad = append(bad, bad[1])
			}
			dst := vfs.NewMem()
			if _, _, e := ReceiveSnapshot(dst, "stage", stream(bad)); e == nil {
				t.Fatal("accepted damaged checkpoint")
			}
			if names, e := dst.List("stage"); e == nil && len(names) != 0 {
				t.Fatal("failed stream left partial files", names)
			}
			if _, e := dst.Stat("escaped"); e == nil {
				t.Fatal("path traversal")
			}
			got, received, e := ReceiveSnapshot(dst, "stage", stream(chunks))
			check(t, e)
			if received != size || !reflect.DeepEqual(got, msg) {
				t.Fatalf("header or length mismatch: %+v %d", got, received)
			}
			dst.Crash()
			for name, want := range files {
				b, e := vfs.ReadFile(dst, filepath.Join("stage", name))
				check(t, e)
				if !bytes.Equal(b, want) {
					t.Fatal("file mismatch", name)
				}
			}
		})
	}
}
func TestIncomingSnapshotSwitchIsAtomic(t *testing.T) {
	for cut := 1; cut <= 25; cut++ {
		t.Run(fmt.Sprint(cut), func(t *testing.T) {
			m := vfs.NewMem()
			old := open(t, m, 80)
			check(t, old.Save(batch(1, 15, 1, 6)))
			check(t, old.Close())
			on := false
			calls := 0
			failure := errors.New("cut power")
			f := vfs.NewFault(m, func(op, path string) error {
				if on {
					calls++
					if calls == cut {
						return failure
					}
				}
				return nil
			})
			l := open(t, f, 80)
			next := batch(11, 13, 4, 12)
			next.Snapshot = &raft.Snapshot{Index: 10, Term: 3, Voters: []uint64{1, 2, 3}}
			on = true
			e := l.Save(next)
			if e != nil && !errors.Is(e, failure) {
				t.Fatal(e)
			}
			m.Crash()
			l = open(t, m, 80)
			h, entries, s := l.State()
			switch s.Index {
			case 0:
				if h.Commit != 6 || len(entries) != 15 {
					t.Fatalf("damaged old log: %+v %d", h, len(entries))
				}
			case 10:
				if h.Commit != 12 || !reflect.DeepEqual(entries, next.Entries) {
					t.Fatalf("incomplete new log: %+v %+v", h, entries)
				}
			default:
				t.Fatal("invalid snapshot index", s)
			}
			n, e := raft.New(raft.Config{ID: 1, Peers: []uint64{1, 2, 3}, HardState: h, Entries: entries, Snapshot: s, Applied: s.Index})
			check(t, e)
			rd, ok := n.Ready()
			if !ok || len(rd.CommittedEntries) != int(h.Commit-s.Index) || rd.CommittedEntries[0].Index != s.Index+1 {
				t.Fatal("wrong replay start")
			}
		})
	}
}

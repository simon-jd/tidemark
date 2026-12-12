package kv

import (
	"bytes"
	"errors"
	"testing"

	"github.com/simon-jd/tidemark/engine"
	pb "github.com/simon-jd/tidemark/proto/tidemark/v1"
	"github.com/simon-jd/tidemark/vfs"
	"google.golang.org/protobuf/proto"
)

func ok(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
func store(t *testing.T, f vfs.FS, dir string) *Machine {
	t.Helper()
	m, err := Open(f, dir, Options{Engine: engine.Options{Scheduler: engine.InlineScheduler{}}})
	ok(t, err)
	return m
}
func apply(t *testing.T, m *Machine, cmd *pb.Command) *pb.Result {
	t.Helper()
	b, err := proto.Marshal(cmd)
	ok(t, err)
	res, err := m.Apply(m.Applied()+1, b)
	ok(t, err)
	return res
}
func register(t *testing.T, m *Machine, ts uint64) uint64 {
	t.Helper()
	r := apply(t, m, &pb.Command{TimestampMs: ts, Operation: &pb.Command_RegisterSession{RegisterSession: &pb.RegisterSessionRequest{}}})
	if r.GetRegisterSession().GetClientId() != m.Applied() {
		t.Fatalf("invalid registration %v", r)
	}
	return r.GetRegisterSession().ClientId
}
func opPut(k, v string) *pb.RequestOp {
	return &pb.RequestOp{Request: &pb.RequestOp_Put{Put: &pb.PutRequest{Key: []byte(k), Value: []byte(v), PrevKv: true}}}
}
func opRange(k string) *pb.RequestOp {
	return &pb.RequestOp{Request: &pb.RequestOp_Range{Range: &pb.RangeRequest{Key: []byte(k)}}}
}
func opDel(k string) *pb.RequestOp {
	return &pb.RequestOp{Request: &pb.RequestOp_DeleteRange{DeleteRange: &pb.DeleteRangeRequest{Key: []byte(k)}}}
}
func sess(id, seq uint64) *pb.Session { return &pb.Session{ClientId: id, Seq: seq, AckedSeq: seq - 1} }
func txn(id, seq uint64, ops ...*pb.RequestOp) *pb.Command {
	return &pb.Command{TimestampMs: seq + 1, Operation: &pb.Command_Txn{Txn: &pb.TxnRequest{Session: sess(id, seq), Success: ops}}}
}
func point(t *testing.T, m *Machine, k string) *pb.KeyValue {
	t.Helper()
	v, err := m.Range(&pb.RangeRequest{Key: []byte(k)})
	ok(t, err)
	if len(v.Kvs) == 0 {
		return nil
	}
	return v.Kvs[0]
}
func TestCompareAndAtomicBranches(t *testing.T) {
	m := store(t, vfs.NewMem(), "db")
	defer m.Close()
	id := register(t, m, 1)
	c := txn(id, 1, opPut("owner", "x"), opPut("r", "one"), opRange("r"))
	c.GetTxn().Compare = []*pb.Compare{{Key: []byte("owner"), Target: pb.CompareTarget_CREATE, Revision: 0}}
	r := apply(t, m, c).GetTxn()
	if !r.Succeeded || r.Revision != 1 || string(r.Responses[2].GetRange().Kvs[0].Value) != "one" {
		t.Fatal(r)
	}
	c = txn(id, 2, opPut("r", "two"), opPut("owner", "y"))
	for _, cmp := range []*pb.Compare{
		{Target: pb.CompareTarget_EXISTS, Exists: true},
		{Target: pb.CompareTarget_VERSION, Revision: 1},
		{Target: pb.CompareTarget_CREATE, Revision: 1},
		{Target: pb.CompareTarget_MOD, Result: pb.CompareResult_LESS, Revision: 2},
		{Target: pb.CompareTarget_VALUE, Value: []byte("x")},
	} {
		cmp.Key = []byte("owner")
		c.GetTxn().Compare = append(c.GetTxn().Compare, cmp)
	}
	r = apply(t, m, c).GetTxn()
	v := point(t, m, "r")
	if !r.Succeeded || r.Revision != 2 || v.Version != 2 || v.CreateRevision != 1 || v.ModRevision != 2 || string(r.Responses[0].GetPut().PrevKv.Value) != "one" {
		t.Fatal(r, v)
	}
	c = txn(id, 3, opPut("owner", "bad"))
	c.GetTxn().Compare = []*pb.Compare{{Key: []byte("owner"), Revision: 1}}
	c.GetTxn().Failure = []*pb.RequestOp{opDel("r"), opPut("z", "ok")}
	r = apply(t, m, c).GetTxn()
	if r.Succeeded || r.Revision != 3 || r.Responses[0].GetDeleteRange().Deleted != 1 || point(t, m, "r") != nil || string(point(t, m, "owner").Value) != "y" {
		t.Fatal(r)
	}
	c = txn(id, 4, opPut("r", "again"))
	r = apply(t, m, c).GetTxn()
	v = point(t, m, "r")
	if v.CreateRevision != 4 || v.Version != 1 || v.ModRevision != 4 {
		t.Fatal(v)
	}
	c = txn(id, 5, opPut("a", "xx"), opPut("b", "yy"), opPut("c", "zz"))
	apply(t, m, c)
	got, e := m.Range(&pb.RangeRequest{Key: []byte("a"), RangeEnd: []byte("z"), Limit: 2})
	ok(t, e)
	if !got.More || len(got.Kvs) != 2 || string(got.Kvs[1].Key) != "b" {
		t.Fatal(got)
	}
	c = txn(id, 6, opDel("a"))
	c.GetTxn().Success[0].GetDeleteRange().RangeEnd = []byte("d")
	if got := apply(t, m, c).GetTxn().Responses[0].GetDeleteRange().Deleted; got != 3 {
		t.Fatal(got)
	}
}
func TestAtomicIndexAndRecovery(t *testing.T) {
	f := vfs.NewMem()
	m := store(t, f, "db")
	id := register(t, m, 1)
	apply(t, m, txn(id, 1, opPut("x", "before"), opPut("y", "1")))
	ok(t, m.Checkpoint("image"))
	d, e := m.DurableApplied()
	ok(t, e)
	if d != 2 {
		t.Fatal(d)
	}
	snap := store(t, f, "image")
	h, e := m.Hash()
	ok(t, e)
	h2, e := snap.Hash()
	ok(t, e)
	if h != h2 || snap.Applied() != 2 {
		t.Fatal("checkpoint mismatch")
	}
	ok(t, snap.Close())
	entry := txn(id, 2, opDel("x"), opPut("y", "2"))
	original := apply(t, m, entry)
	after, e := m.Hash()
	ok(t, e)
	d, e = m.DurableApplied()
	ok(t, e)
	if d != 2 || m.Applied() != 3 {
		t.Fatal("volatile apply exposed as durable", d, m.Applied())
	}
	if err := m.CanCompact(3); !errors.Is(err, ErrNotDurable) {
		t.Fatal(err)
	}
	if _, err := m.Apply(5, nil); err == nil {
		t.Fatal("index gap accepted")
	}
	f.Crash()
	m = store(t, f, "db")
	defer m.Close()
	if m.Applied() != 2 || string(point(t, m, "x").Value) != "before" || string(point(t, m, "y").Value) != "1" {
		t.Fatal("partial batch")
	}
	if !proto.Equal(original, apply(t, m, entry)) {
		t.Fatal("replay returned a different reply")
	}
	h, e = m.Hash()
	ok(t, e)
	if h != after || h == h2 {
		t.Fatal("replay mismatch")
	}
	_, e = m.Apply(4, nil)
	ok(t, e)
	if m.Applied() != 4 || m.Revision() != 2 {
		t.Fatal("noop modified user revision")
	}
}
func TestAtomicIndexInOneBatch(t *testing.T) {
	f := vfs.NewMem()
	q := &engine.ManualScheduler{}
	m, e := Open(f, "db", Options{Engine: engine.Options{MemtableBytes: 1, Scheduler: q}})
	ok(t, e)
	id := register(t, m, 1)
	q.Drain()
	apply(t, m, txn(id, 1, opPut("x", "1"), opPut("y", "1")))
	if !q.Step() {
		t.Fatal("missing batch")
	}
	f.Crash()
	restart := store(t, f, "db")
	defer restart.Close()
	if restart.Applied() != 2 || point(t, restart, "x") == nil || point(t, restart, "y") == nil {
		t.Fatal("partial durable batch")
	}
}
func TestBoundariesAndBadPayload(t *testing.T) {
	m := store(t, vfs.NewMem(), "db")
	defer m.Close()
	id := register(t, m, 1)
	c := txn(id, 1, opPut("k", "x"))
	p := c.GetTxn().Success[0].GetPut()
	p.Key = bytes.Repeat([]byte{1}, 4096)
	p.Value = make([]byte, 1<<20)
	ok(t, m.Validate(c))
	p.Value = append(p.Value, 1)
	if m.Validate(c) == nil {
		t.Fatal("large value")
	}
	p.Value = nil
	p.Key = append(p.Key, 2)
	if m.Validate(c) == nil {
		t.Fatal("large key")
	}
	c = txn(id, 1, opPut("one", ""), opPut("two", ""))
	for _, op := range c.GetTxn().Success {
		op.GetPut().Value = make([]byte, 800<<10)
	}
	if m.Validate(c) == nil {
		t.Fatal("oversized entry")
	}
	if _, e := m.Apply(2, []byte{0xff}); e == nil || m.Applied() != 1 {
		t.Fatal("malformed replication record accepted")
	}
}

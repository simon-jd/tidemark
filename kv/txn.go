package kv

import (
	"bytes"
	"cmp"
	"errors"
	"slices"

	"github.com/simon-jd/tidemark/engine"
	pb "github.com/simon-jd/tidemark/proto/tidemark/v1"
	"google.golang.org/protobuf/proto"
)

// A transaction starts with a read-only compare phase. Operations in the
// selected branch see preceding operations, all under one new revision.
// Values are immutable, including previous values returned to the client.
type change struct{ before, after *pb.KeyValue }
type transaction struct {
	m     *Machine
	dirty map[string]change
}

func (t *transaction) get(k []byte) (*pb.KeyValue, error) {
	if v, ok := t.dirty[string(k)]; ok {
		return v.after, nil
	}
	b, ok, e := t.m.db.Get(dataKey(k))
	if e != nil || !ok {
		return nil, e
	}
	v := new(pb.KeyValue)
	if e := proto.Unmarshal(b, v); e != nil {
		return nil, e
	}
	return v, nil
}
func (t *transaction) set(k []byte, prev, next *pb.KeyValue) {
	if c, ok := t.dirty[string(k)]; ok {
		prev = c.before
	}
	t.dirty[string(k)] = change{prev, next}
}
func (t *transaction) compare(c *pb.Compare) (bool, error) {
	v, err := t.get(c.Key)
	if err != nil {
		return false, err
	}
	var order int
	switch c.Target {
	case pb.CompareTarget_MOD:
		order = cmp.Compare(v.GetModRevision(), c.Revision)
	case pb.CompareTarget_CREATE:
		order = cmp.Compare(v.GetCreateRevision(), c.Revision)
	case pb.CompareTarget_VERSION:
		order = cmp.Compare(v.GetVersion(), c.Revision)
	case pb.CompareTarget_VALUE:
		order = bytes.Compare(v.GetValue(), c.Value)
	case pb.CompareTarget_EXISTS:
		if (v != nil) != c.Exists {
			if c.Exists {
				order = -1
			} else {
				order = 1
			}
		}
	}
	switch c.Result {
	case pb.CompareResult_NOT_EQUAL:
		return order != 0, nil
	case pb.CompareResult_LESS:
		return order < 0, nil
	case pb.CompareResult_GREATER:
		return order > 0, nil
	default:
		return order == 0, nil
	}
}
func (t *transaction) flush(b *engine.Batch) error {
	keys := make([]string, 0, len(t.dirty))
	for k := range t.dirty {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, k := range keys {
		c := t.dirty[k]
		raw := []byte(k)
		t.m.note(raw, c.after)
		if a, z := c.before.GetLease(), c.after.GetLease(); a != z {
			if a != 0 {
				b.Delete(attachment(a, raw))
			}
			if z != 0 {
				b.Set(attachment(z, raw), nil)
			}
		}
		if c.after == nil {
			b.Delete(dataKey(raw))
			continue
		}
		data, e := encoding.Marshal(c.after)
		if e != nil {
			return e
		}
		b.Set(dataKey(raw), data)
	}
	return nil
}
func (t *transaction) revision() uint64 {
	if len(t.dirty) > 0 {
		return t.m.revision + 1
	}
	return t.m.revision
}
func (t *transaction) put(p *pb.PutRequest) (*pb.PutResponse, error) {
	if p.Lease != 0 {
		_, ok, e := t.m.db.Get(key(leaseKey, p.Lease))
		if e != nil {
			return nil, e
		}
		if !ok {
			return nil, ErrLeaseNotFound
		}
	}
	prev, e := t.get(p.Key)
	if e != nil {
		return nil, e
	}
	rev := t.m.revision + 1
	v := &pb.KeyValue{Key: p.Key, Value: p.Value, Version: prev.GetVersion() + 1, CreateRevision: rev, ModRevision: rev, Lease: p.Lease}
	if prev != nil {
		v.CreateRevision = prev.CreateRevision
	}
	t.set(p.Key, prev, v)
	r := &pb.PutResponse{Revision: rev}
	if p.PrevKv {
		r.PrevKv = prev
	}
	return r, nil
}
func (t *transaction) del(d *pb.DeleteRangeRequest) (*pb.DeleteRangeResponse, error) {
	keys, _, err := t.lookup(d.Key, d.RangeEnd, 0)
	if err != nil {
		return nil, err
	}
	for _, v := range keys {
		t.set(v.Key, v, nil)
	}
	return &pb.DeleteRangeResponse{Revision: t.revision(), Deleted: uint64(len(keys))}, nil
}

var ErrLeaseNotFound = errors.New("LEASE_NOT_FOUND")

func (m *Machine) transaction(b *engine.Batch, request *pb.TxnRequest) (*pb.Result, uint64, error) {
	t := transaction{m: m, dirty: make(map[string]change)}
	success := true
	for _, c := range request.Compare {
		match, e := t.compare(c)
		if e != nil {
			return nil, 0, e
		}
		if !match {
			success = false
			break
		}
	}
	ops := request.Success
	if !success {
		ops = request.Failure
	}
	r := &pb.TxnResponse{Succeeded: success, Responses: make([]*pb.ResponseOp, 0, len(ops))}
	for _, op := range ops {
		response := new(pb.ResponseOp)
		switch {
		case op.GetPut() != nil:
			v, e := t.put(op.GetPut())
			if errors.Is(e, ErrLeaseNotFound) {
				return &pb.Result{Error: e.Error()}, m.revision, nil
			}
			if e != nil {
				return nil, 0, e
			}
			response.Response = &pb.ResponseOp_Put{Put: v}
		case op.GetDeleteRange() != nil:
			v, e := t.del(op.GetDeleteRange())
			if e != nil {
				return nil, 0, e
			}
			response.Response = &pb.ResponseOp_DeleteRange{DeleteRange: v}
		default:
			v, e := t.scan(op.GetRange())
			if e != nil {
				return nil, 0, e
			}
			response.Response = &pb.ResponseOp_Range{Range: v}
		}
		r.Responses = append(r.Responses, response)
	}
	r.Revision = t.revision()
	if e := t.flush(b); e != nil {
		return nil, 0, e
	}
	return &pb.Result{Response: &pb.Result_Txn{Txn: r}}, r.Revision, nil
}

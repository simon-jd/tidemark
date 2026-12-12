package kv

import (
	"bytes"
	"slices"

	pb "github.com/simon-jd/tidemark/proto/tidemark/v1"
	"google.golang.org/protobuf/proto"
)

func (m *Machine) Range(r *pb.RangeRequest) (*pb.RangeResponse, error) {
	if e := m.bounds(r.GetKey(), r.GetRangeEnd()); e != nil {
		return nil, e
	}
	return (&transaction{m: m}).scan(r)
}
func (t *transaction) scan(r *pb.RangeRequest) (*pb.RangeResponse, error) {
	kvs, more, err := t.lookup(r.Key, r.RangeEnd, r.Limit)
	return &pb.RangeResponse{Revision: t.revision(), Kvs: kvs, More: more}, err
}
func (t *transaction) lookup(start, end []byte, limit uint64) ([]*pb.KeyValue, bool, error) {
	if len(end) == 0 {
		v, e := t.get(start)
		if e != nil || v == nil {
			return nil, false, e
		}
		return []*pb.KeyValue{v}, false, nil
	}
	upper := dataKey(end)
	if unbounded(end) {
		upper = []byte{userKey + 1}
	}
	var staged []string
	for k := range t.dirty {
		if k >= string(start) && (unbounded(end) || k < string(end)) {
			staged = append(staged, k)
		}
	}
	slices.Sort(staged)
	var values []*pb.KeyValue
	var more bool
	add := func(v *pb.KeyValue) bool {
		if v == nil {
			return true
		}
		if limit > 0 && uint64(len(values)) >= limit {
			more = true
			return false
		}
		values = append(values, v)
		return true
	}
	var decodeErr error
	err := t.m.db.Scan(dataKey(start), upper, func(k, b []byte) bool {
		raw := k[1:]
		for len(staged) > 0 && bytes.Compare([]byte(staged[0]), raw) < 0 {
			if !add(t.dirty[staged[0]].after) {
				return false
			}
			staged = staged[1:]
		}
		if len(staged) > 0 && staged[0] == string(raw) {
			v := t.dirty[staged[0]].after
			staged = staged[1:]
			return add(v)
		}
		item := new(pb.KeyValue)
		if decodeErr = proto.Unmarshal(b, item); decodeErr != nil {
			return false
		}
		return add(item)
	})
	if err != nil {
		return nil, false, err
	}
	if decodeErr != nil {
		return nil, false, decodeErr
	}
	if !more {
		for _, k := range staged {
			if !add(t.dirty[k].after) {
				break
			}
		}
	}
	return values, more, nil
}

package history

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"

	pb "github.com/simon-jd/tidemark/proto/tidemark/v1"
)

func account(i int) []byte  { return []byte{'a', byte(i)} }
func register(i int) []byte { return []byte{'r', byte(i)} }
func put(k []byte, v uint64, prev bool) *pb.RequestOp {
	p := &pb.PutRequest{Key: k, Value: binary.BigEndian.AppendUint64(nil, v), PrevKv: prev}
	return &pb.RequestOp{Request: &pb.RequestOp_Put{Put: p}}
}
func scan(r *pb.RangeRequest) *pb.RequestOp {
	return &pb.RequestOp{Request: &pb.RequestOp_Range{Range: r}}
}
func compare(k []byte, ver uint64) *pb.Compare {
	return &pb.Compare{Key: k, Target: pb.CompareTarget_VERSION, Revision: ver}
}
func bank() *pb.RangeRequest { return &pb.RangeRequest{Key: []byte("a"), RangeEnd: []byte("b")} }
func All() *pb.RangeRequest  { return &pb.RangeRequest{Key: []byte{0}, RangeEnd: []byte{0}} }
func Bootstrap() *pb.TxnRequest {
	r := new(pb.TxnRequest)
	for i := range Accounts {
		r.Compare = append(r.Compare, compare(account(i), 0))
		r.Success = append(r.Success, put(account(i), Total/Accounts, false))
	}
	return r
}
func (o Op) Read() *pb.RangeRequest {
	if o.Ledger() {
		return bank()
	}
	return &pb.RangeRequest{Key: register(o.Key)}
}
func (o Op) Txn() *pb.TxnRequest {
	t := new(pb.TxnRequest)
	if o.Kind == Transfer {
		from, to := account(o.From), account(o.To)
		t.Compare = []*pb.Compare{compare(from, o.Source.Version), compare(to, o.Dest.Version)}
		t.Success = []*pb.RequestOp{put(from, o.Source.Value-o.Amount, false), put(to, o.Dest.Value+o.Amount, false), scan(bank())}
		t.Failure = []*pb.RequestOp{scan(bank())}
	} else {
		k := register(o.Key)
		if o.Kind == CAS {
			t.Compare = []*pb.Compare{compare(k, o.Expect)}
			t.Failure = []*pb.RequestOp{scan(o.Read())}
		}
		t.Success = []*pb.RequestOp{put(k, o.Value, true)}
	}
	return t
}

var errReply = errors.New("unexpected KV response")

func decodeCell(item *pb.KeyValue, key []byte) (Cell, error) {
	if item == nil {
		return Cell{}, nil
	}
	if !bytes.Equal(item.Key, key) || len(item.Value) != 8 || item.Version == 0 {
		return Cell{}, errReply
	}
	return Cell{binary.BigEndian.Uint64(item.Value), item.Version}, nil
}
func decodeBank(items []*pb.KeyValue) (Balances, error) {
	var b Balances
	if len(items) != Accounts {
		return b, fmt.Errorf("%w: got %d accounts", errReply, len(items))
	}
	for i, v := range items {
		c, e := decodeCell(v, account(i))
		if e != nil {
			return b, e
		}
		b[i] = c
	}
	if !b.Valid() {
		return b, ErrTotal
	}
	return b, nil
}

func Decode(r *pb.RangeResponse) (Snapshot, error) {
	var s Snapshot
	if r == nil || r.More || len(r.Kvs) < Accounts {
		return s, errReply
	}
	var e error
	s.Bank, e = decodeBank(r.Kvs[:Accounts])
	if e != nil {
		return s, e
	}
	prev := -1
	for _, v := range r.Kvs[Accounts:] {
		if len(v.GetKey()) != 2 {
			return s, errReply
		}
		i := int(v.Key[1])
		if i >= Registers || i <= prev {
			return s, errReply
		}
		s.Reg[i], e = decodeCell(v, register(i))
		if e != nil {
			return s, e
		}
		prev = i
	}
	return s, nil
}
func (o Op) ReadResult(r *pb.RangeResponse) (Answer, error) {
	if r == nil || r.More {
		return Answer{}, errReply
	}
	if o.Ledger() {
		b, e := decodeBank(r.Kvs)
		return Answer{Bank: b}, e
	}
	if len(r.Kvs) == 0 {
		return Answer{}, nil
	}
	if len(r.Kvs) != 1 {
		return Answer{}, errReply
	}
	c, e := decodeCell(r.Kvs[0], register(o.Key))
	return Answer{Cell: c}, e
}
func (o Op) WriteResult(t *pb.TxnResponse) (Answer, error) {
	if t == nil {
		return Answer{}, errReply
	}
	if o.Kind == Transfer && t.Succeeded {
		if len(t.Responses) != 3 || t.Responses[0].GetPut() == nil || t.Responses[1].GetPut() == nil {
			return Answer{}, errReply
		}
		a, e := o.ReadResult(t.Responses[2].GetRange())
		a.Written = true
		return a, e
	}
	if len(t.Responses) != 1 {
		return Answer{}, errReply
	}
	if !t.Succeeded {
		return o.ReadResult(t.Responses[0].GetRange())
	}
	p := t.Responses[0].GetPut()
	if p == nil {
		return Answer{}, errReply
	}
	v, e := decodeCell(p.PrevKv, register(o.Key))
	return Answer{Cell: v, Written: true}, e
}

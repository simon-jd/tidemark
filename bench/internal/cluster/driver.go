package cluster

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync/atomic"

	"github.com/simon-jd/tidemark/bench/internal/load"
	"github.com/simon-jd/tidemark/client"
	tm "github.com/simon-jd/tidemark/proto/tidemark/v1"
	ep "go.etcd.io/etcd/api/v3/etcdserverpb"
)

type Tidemark struct{ c *client.Client }
type Etcd struct {
	api         ep.KVClient
	previous    atomic.Int64
	Compactions atomic.Int64
}

func tmPut(k, v []byte) *tm.RequestOp {
	return &tm.RequestOp{Request: &tm.RequestOp_Put{Put: &tm.PutRequest{Key: k, Value: v}}}
}
func tmExists(k []byte) *tm.Compare {
	return &tm.Compare{Key: k, Target: tm.CompareTarget_VERSION, Result: tm.CompareResult_GREATER}
}
func etcdPut(k, v []byte) *ep.RequestOp {
	return &ep.RequestOp{Request: &ep.RequestOp_RequestPut{RequestPut: &ep.PutRequest{Key: k, Value: v}}}
}
func etcdExists(k []byte) *ep.Compare {
	return &ep.Compare{Key: k, Target: ep.Compare_VERSION, Result: ep.Compare_GREATER, TargetUnion: &ep.Compare_Version{Version: 0}}
}

func (g *Group) Preload(ctx context.Context, size int) error {
	for offset := 0; offset < load.Keys; offset += 64 {
		stop := min(load.Keys, offset+64)
		var ok bool
		if g.TM != nil {
			q := new(tm.TxnRequest)
			for i := offset; i < stop; i++ {
				q.Success = append(q.Success, tmPut(load.Key(i), load.Value(i, size)))
			}
			r, e := g.TM.Txn(ctx, q)
			if e != nil {
				return e
			}
			ok = r.Succeeded && len(r.Responses) == stop-offset
		} else {
			q := new(ep.TxnRequest)
			for i := offset; i < stop; i++ {
				q.Success = append(q.Success, etcdPut(load.Key(i), load.Value(i, size)))
			}
			r, e := g.Etcd.api.Txn(ctx, q)
			if e != nil {
				return e
			}
			ok = r.Succeeded && len(r.Responses) == stop-offset
		}
		if !ok {
			return fmt.Errorf("preload failed at %d", offset)
		}
	}
	return nil
}

var errRead = errors.New("wrong key or value length")
var errTxn = errors.New("transaction did not apply both writes")

func (t Tidemark) Execute(ctx context.Context, q load.Request) error {
	switch q.Kind {
	case load.Read:
		r, e := t.c.Range(ctx, &tm.RangeRequest{Key: q.Key})
		if e != nil {
			return e
		}
		if len(r.Kvs) != 1 || !bytes.Equal(r.Kvs[0].Key, q.Key) || len(r.Kvs[0].Value) != len(q.Value) {
			return errRead
		}
		return nil
	case load.Write:
		_, e := t.c.Put(ctx, &tm.PutRequest{Key: q.Key, Value: q.Value})
		return e
	case load.Transaction:
		r, e := t.c.Txn(ctx, &tm.TxnRequest{Compare: []*tm.Compare{tmExists(q.Key), tmExists(q.Other)}, Success: []*tm.RequestOp{tmPut(q.Key, q.Value), tmPut(q.Other, q.Value)}})
		if e != nil {
			return e
		}
		if !r.Succeeded || len(r.Responses) != 2 || r.Responses[0].GetPut() == nil || r.Responses[1].GetPut() == nil {
			return errTxn
		}
		return nil
	}
	return errors.New("unsupported operation")
}
func (t *Etcd) maintenance(ctx context.Context, rev int64) error {
	prev := t.previous.Load()
	if rev-prev >= 50000 && t.previous.CompareAndSwap(prev, rev) {
		// Charge this logical compaction RPC to the triggering operation.
		if _, e := t.api.Compact(ctx, &ep.CompactionRequest{Revision: rev - 10000}); e != nil {
			return e
		}
		t.Compactions.Add(1)
	}
	return nil
}
func (t *Etcd) Execute(ctx context.Context, q load.Request) error {
	switch q.Kind {
	case load.Read:
		r, e := t.api.Range(ctx, &ep.RangeRequest{Key: q.Key})
		if e != nil {
			return e
		}
		if len(r.Kvs) != 1 || !bytes.Equal(r.Kvs[0].Key, q.Key) || len(r.Kvs[0].Value) != len(q.Value) {
			return errRead
		}
		return nil
	case load.Write:
		r, e := t.api.Put(ctx, &ep.PutRequest{Key: q.Key, Value: q.Value})
		if e != nil {
			return e
		}
		return t.maintenance(ctx, r.Header.Revision)
	case load.Transaction:
		r, e := t.api.Txn(ctx, &ep.TxnRequest{Compare: []*ep.Compare{etcdExists(q.Key), etcdExists(q.Other)}, Success: []*ep.RequestOp{etcdPut(q.Key, q.Value), etcdPut(q.Other, q.Value)}})
		if e != nil {
			return e
		}
		if !r.Succeeded || len(r.Responses) != 2 || r.Responses[0].GetResponsePut() == nil || r.Responses[1].GetResponsePut() == nil {
			return errTxn
		}
		return t.maintenance(ctx, r.Header.Revision)
	}
	return errors.New("unsupported operation")
}

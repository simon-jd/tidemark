//go:build integration

package integration

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/simon-jd/tidemark/internal/lab"
	pb "github.com/simon-jd/tidemark/proto/tidemark/v1"
)

func check(t *testing.T, e error) {
	t.Helper()
	if e != nil {
		t.Fatal(e)
	}
}
func start(t *testing.T, args ...string) (context.Context, *lab.Cluster) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 35*time.Second)
	t.Cleanup(cancel)
	g, e := lab.New(os.Getenv("TM_DATA"), os.Getenv("TM_BIN"), 3, args...)
	check(t, e)
	t.Cleanup(func() {
		if err := g.Close(); err != nil {
			t.Error(err)
		}
	})
	check(t, g.StartAll())
	return ctx, g
}
func TestPutTxnKillAndRead(t *testing.T) {
	ctx, g := start(t)
	old, e := g.Leader(ctx)
	check(t, e)
	api := g.Peer(old)
	reg, e := api.RegisterSession(ctx, &pb.RegisterSessionRequest{})
	check(t, e)
	_, e = api.Put(ctx, &pb.PutRequest{Key: []byte("key"), Value: []byte("initial"), Session: &pb.Session{ClientId: reg.ClientId, Seq: 1}})
	check(t, e)
	task := &pb.TxnRequest{Compare: []*pb.Compare{{Key: []byte("key"), Revision: 1}}, Success: []*pb.RequestOp{{Request: &pb.RequestOp_Put{Put: &pb.PutRequest{Key: []byte("key"), Value: []byte("last")}}}}, Session: &pb.Session{ClientId: reg.ClientId, Seq: 2}}
	before, e := api.Txn(ctx, task)
	check(t, e)
	if !before.Succeeded {
		t.Fatal(before)
	}
	check(t, g.Kill(old))
	next, e := g.Leader(ctx)
	check(t, e)
	v, e := g.Peer(next).Range(ctx, &pb.RangeRequest{Key: []byte("key")})
	check(t, e)
	if len(v.Kvs) != 1 || string(v.Kvs[0].Value) != "last" || v.Kvs[0].Version != 2 {
		t.Fatal(v)
	}
	dup, e := g.Peer(next).Txn(ctx, task)
	check(t, e)
	if !dup.Succeeded || dup.Revision != before.Revision {
		t.Fatal(dup)
	}
	check(t, g.Start(old))
}

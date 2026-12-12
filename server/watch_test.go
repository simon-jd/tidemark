package server

import (
	"context"
	"testing"
	"time"

	"github.com/simon-jd/tidemark/kv"
	pb "github.com/simon-jd/tidemark/proto/tidemark/v1"
	watchpb "github.com/simon-jd/tidemark/proto/tidemark/watch/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

func TestWatchGapAndBackpressure(t *testing.T) {
	w := newFeed(100)
	w.reset(8)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	if _, e := w.next(ctx, 8); status.Code(e) != codes.OutOfRange {
		t.Fatal("missed recovery gap", e)
	}
	for i := uint64(9); i <= 30; i++ {
		w.append(i, []kv.Change{{Key: []byte("key")}})
	}
	if _, e := w.next(ctx, 9); status.Code(e) != codes.OutOfRange {
		t.Fatal("slow subscriber skipped a gap", e)
	}
	v, e := w.next(ctx, 30)
	check(t, e)
	if len(v.Changes) != 1 || !v.Changes[0].Deleted {
		t.Fatal(v)
	}
	w.reset(100)
	if _, e := w.next(ctx, 31); status.Code(e) != codes.OutOfRange {
		t.Fatal(e)
	}
}
func TestWatchReplayTxnAndLeaseDeletion(t *testing.T) {
	g := start(t, 1)
	id := g.leader()
	api := g.api[id]
	reg, e := api.RegisterSession(g.ctx, &pb.RegisterSessionRequest{})
	check(t, e)
	session := func(seq uint64) *pb.Session { return &pb.Session{ClientId: reg.ClientId, Seq: seq, AckedSeq: seq - 1} }
	l, e := api.LeaseGrant(g.ctx, &pb.LeaseGrantRequest{TtlMs: 30000, Session: session(1)})
	check(t, e)
	put := func(k string) *pb.RequestOp {
		return &pb.RequestOp{Request: &pb.RequestOp_Put{Put: &pb.PutRequest{Key: []byte(k), Value: []byte("v"), Lease: l.Id}}}
	}
	op := &pb.TxnRequest{Session: session(2), Success: []*pb.RequestOp{put("b"), put("a")}}
	_, e = api.Txn(g.ctx, op)
	check(t, e)
	_, e = api.Txn(g.ctx, op)
	check(t, e)
	cc, e := grpc.NewClient("passthrough:///"+g.peers[id], grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithContextDialer(g.dial))
	check(t, e)
	defer cc.Close()
	stream, e := watchpb.NewChangeFeedClient(cc).Watch(g.ctx, &watchpb.WatchRequest{StartRevision: 1})
	check(t, e)
	first, e := stream.Recv()
	check(t, e)
	if first.Revision != 1 || len(first.Changes) != 2 || string(first.Changes[0].Kv.Key) != "a" || string(first.Changes[1].Kv.Key) != "b" {
		t.Fatal(first)
	}
	_, e = api.LeaseRevoke(g.ctx, &pb.LeaseRevokeRequest{Id: l.Id, Session: session(3)})
	check(t, e)
	second, e := stream.Recv()
	check(t, e)
	if second.Revision != 2 || len(second.Changes) != 2 || !second.Changes[0].Deleted || !second.Changes[1].Deleted || string(second.Changes[1].Key) != "b" {
		t.Fatal(second)
	}
}

package server

import (
	"context"
	"io"
	"strconv"

	pb "github.com/simon-jd/tidemark/proto/tidemark/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func submit[T any](n *node, ctx context.Context, req any) (*T, error) {
	q := &call{ctx: ctx, req: req, out: make(chan answer, 1)}
	select {
	case n.calls <- q:
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-n.ctx.Done():
		return nil, status.Error(codes.Unavailable, "node stopped")
	}
	select {
	case a := <-q.out:
		if a.err != nil {
			if a.leader != 0 {
				_ = grpc.SetTrailer(ctx, metadata.Pairs("leader", n.config.Peers[a.leader], "leader-id", strconv.FormatUint(a.leader, 10)))
			}
			return nil, a.err
		}
		return a.v.(*T), nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-n.ctx.Done():
		return nil, status.Error(codes.Unavailable, "node stopped")
	}
}
func (n *node) Range(ctx context.Context, r *pb.RangeRequest) (*pb.RangeResponse, error) {
	return submit[pb.RangeResponse](n, ctx, r)
}
func (n *node) Put(ctx context.Context, r *pb.PutRequest) (*pb.PutResponse, error) {
	op := &pb.RequestOp{Request: &pb.RequestOp_Put{Put: &pb.PutRequest{Key: r.Key, Value: r.Value, Lease: r.Lease, PrevKv: r.PrevKv}}}
	t, e := n.Txn(ctx, &pb.TxnRequest{Session: r.Session, Success: []*pb.RequestOp{op}})
	if e != nil {
		return nil, e
	}
	if len(t.Responses) != 1 || t.Responses[0].GetPut() == nil {
		return nil, status.Error(codes.Aborted, "SESSION_SEQUENCE_REUSED")
	}
	return t.Responses[0].GetPut(), nil
}
func (n *node) DeleteRange(ctx context.Context, r *pb.DeleteRangeRequest) (*pb.DeleteRangeResponse, error) {
	op := &pb.RequestOp{Request: &pb.RequestOp_DeleteRange{DeleteRange: &pb.DeleteRangeRequest{Key: r.Key, RangeEnd: r.RangeEnd}}}
	t, e := n.Txn(ctx, &pb.TxnRequest{Session: r.Session, Success: []*pb.RequestOp{op}})
	if e != nil {
		return nil, e
	}
	if len(t.Responses) != 1 || t.Responses[0].GetDeleteRange() == nil {
		return nil, status.Error(codes.Aborted, "SESSION_SEQUENCE_REUSED")
	}
	return t.Responses[0].GetDeleteRange(), nil
}
func (n *node) Txn(ctx context.Context, t *pb.TxnRequest) (*pb.TxnResponse, error) {
	out, e := submit[pb.Result](n, ctx, &pb.Command{Operation: &pb.Command_Txn{Txn: t}})
	if e == nil && out.GetTxn() == nil {
		return nil, status.Error(codes.Aborted, "SESSION_SEQUENCE_REUSED")
	}
	return out.GetTxn(), e
}
func (n *node) RegisterSession(ctx context.Context, r *pb.RegisterSessionRequest) (*pb.RegisterSessionResponse, error) {
	out, e := submit[pb.Result](n, ctx, &pb.Command{Operation: &pb.Command_RegisterSession{RegisterSession: r}})
	return out.GetRegisterSession(), e
}
func (n *node) LeaseGrant(ctx context.Context, r *pb.LeaseGrantRequest) (*pb.LeaseGrantResponse, error) {
	out, e := submit[pb.Result](n, ctx, &pb.Command{Operation: &pb.Command_Grant{Grant: r}})
	if e == nil && out.GetGrant() == nil {
		return nil, status.Error(codes.Aborted, "SESSION_SEQUENCE_REUSED")
	}
	return out.GetGrant(), e
}
func (n *node) LeaseKeepAlive(stream grpc.BidiStreamingServer[pb.LeaseKeepAliveRequest, pb.LeaseKeepAliveResponse]) error {
	for {
		r, e := stream.Recv()
		if e == io.EOF {
			return nil
		}
		if e != nil {
			return e
		}
		out, e := submit[pb.LeaseKeepAliveResponse](n, stream.Context(), r)
		if e != nil {
			return e
		}
		if err := stream.Send(out); err != nil {
			return err
		}
	}
}
func (n *node) LeaseRevoke(ctx context.Context, r *pb.LeaseRevokeRequest) (*pb.LeaseRevokeResponse, error) {
	out, e := submit[pb.Result](n, ctx, &pb.Command{Operation: &pb.Command_Revoke{Revoke: r}})
	if e == nil && out.GetRevoke() == nil {
		return nil, status.Error(codes.Aborted, "SESSION_SEQUENCE_REUSED")
	}
	return out.GetRevoke(), e
}
func (n *node) Status(ctx context.Context, r *pb.StatusRequest) (*pb.StatusResponse, error) {
	return submit[pb.StatusResponse](n, ctx, r)
}
func (n *node) MemberList(ctx context.Context, r *pb.MemberListRequest) (*pb.MemberListResponse, error) {
	return submit[pb.MemberListResponse](n, ctx, r)
}
func (n *node) TransferLeader(ctx context.Context, r *pb.TransferLeaderRequest) (*pb.TransferLeaderResponse, error) {
	return submit[pb.TransferLeaderResponse](n, ctx, r)
}
func (n *node) Snapshot(ctx context.Context, r *pb.SnapshotRequest) (*pb.SnapshotResponse, error) {
	return submit[pb.SnapshotResponse](n, ctx, r)
}

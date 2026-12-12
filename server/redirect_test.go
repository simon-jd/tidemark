package server

import (
	"context"
	"testing"

	pb "github.com/simon-jd/tidemark/proto/tidemark/v1"
	"github.com/simon-jd/tidemark/raft"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestRedirectDuringElectionHasNoTrailingWhitespace(t *testing.T) {
	core, err := raft.New(raft.Config{ID: 1, Peers: []uint64{1, 2, 3}})
	if err != nil {
		t.Fatal(err)
	}
	n := node{core: core, config: Config{Peers: map[uint64]string{1: "one", 2: "two", 3: "three"}}}
	q := &call{ctx: context.Background(), req: &pb.Command{Operation: &pb.Command_Txn{Txn: &pb.TxnRequest{}}}, out: make(chan answer, 1)}
	if err := n.accept(q); err != nil {
		t.Fatal(err)
	}
	res := <-q.out
	s := status.Convert(res.err)
	if s.Code() != codes.FailedPrecondition || s.Message() != "NOT_LEADER 0" || res.leader != 0 {
		t.Fatalf("unknown leader must be a complete grpc-message without an address or trailing space, got %s %q leader=%d", s.Code(), s.Message(), res.leader)
	}
}

//go:build integration

package integration

import (
	"context"
	"errors"
	"net"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/simon-jd/tidemark/client"
	"github.com/simon-jd/tidemark/internal/lab"
	pb "github.com/simon-jd/tidemark/proto/tidemark/v1"
)

func TestProxyDropsReplyAfterCommit(t *testing.T) {
	ctx, g := start(t)
	leader, e := g.Leader(ctx)
	check(t, e)
	target := g.Addresses[leader-1]
	addr := lab.Addr(6)
	check(t, lab.Reserve([]string{addr}))
	sock := filepath.Join(g.Dir, "proxy.sock")
	p, e := lab.Launch(filepath.Join(g.Bin, "faultproxy"), filepath.Join(g.Dir, "proxy.log"), "--listen", addr, "--target", target, "--control", sock)
	check(t, e)
	t.Cleanup(func() {
		if e := p.Kill(); e != nil {
			t.Error(e)
		}
	})
	c, e := client.New(client.Options{Endpoints: []string{g.Addresses[leader%3]}, Dialer: func(ctx context.Context, s string) (net.Conn, error) {
		if s == target {
			s = addr
		}
		return (&net.Dialer{}).DialContext(ctx, "tcp", s)
	}})
	check(t, e)
	defer c.Close()
	_, e = c.Register(ctx)
	check(t, e)
	_, e = lab.Control(sock, "drop-next-reply")
	check(t, e)
	r, e := c.Txn(ctx, &pb.TxnRequest{Success: []*pb.RequestOp{{Request: &pb.RequestOp_Put{Put: &pb.PutRequest{Key: []byte("x"), Value: []byte("once")}}}}})
	check(t, e)
	s, e := lab.Control(sock, "stats")
	check(t, e)
	if r.Revision != 1 || !strings.Contains(s, `"dropped_replies":1`) {
		t.Fatal(r, s)
	}
	check(t, g.Kill(leader))
	v, e := c.Range(ctx, &pb.RangeRequest{Key: []byte("x")})
	check(t, e)
	if len(v.Kvs) != 1 || v.Kvs[0].Version != 1 || string(v.Kvs[0].Value) != "once" {
		t.Fatal(v)
	}
}
func TestExpiredSession(t *testing.T) {
	ctx, g := start(t, "--session-ttl", "100ms")
	c, e := client.New(client.Options{Endpoints: g.Addresses})
	check(t, e)
	defer c.Close()
	_, e = c.Register(ctx)
	check(t, e)
	time.Sleep(160 * time.Millisecond)
	_, e = c.Put(ctx, &pb.PutRequest{Key: []byte("never")})
	if !errors.Is(e, client.ErrOutcomeUnknown) {
		t.Fatal(e)
	}
	v, e := c.Range(ctx, &pb.RangeRequest{Key: []byte("never")})
	check(t, e)
	if len(v.Kvs) != 0 {
		t.Fatal(v)
	}
}

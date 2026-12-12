package client_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/simon-jd/tidemark/client"
	"github.com/simon-jd/tidemark/faultproxy"
	"github.com/simon-jd/tidemark/kv"
	pb "github.com/simon-jd/tidemark/proto/tidemark/v1"
	"github.com/simon-jd/tidemark/server"
	"github.com/simon-jd/tidemark/vfs"
	"google.golang.org/grpc/test/bufconn"
)

func check(t *testing.T, e error) {
	t.Helper()
	if e != nil {
		t.Fatal(e)
	}
}

type testSystem struct {
	ctx     context.Context
	peers   map[uint64]string
	proxies map[string]*faultproxy.Proxy
	stops   map[uint64]context.CancelFunc
	dial    func(context.Context, string) (net.Conn, error)
}

func system(t *testing.T, size int, ttl uint64) *testSystem {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	g := &testSystem{ctx: ctx, peers: map[uint64]string{}, proxies: map[string]*faultproxy.Proxy{}, stops: map[uint64]context.CancelFunc{}}
	backends, frontends := map[string]*bufconn.Listener{}, map[string]*bufconn.Listener{}
	direct := func(ctx context.Context, addr string) (net.Conn, error) { return backends[addr].DialContext(ctx) }
	g.dial = func(ctx context.Context, addr string) (net.Conn, error) { return frontends[addr].DialContext(ctx) }
	for id := 1; id <= size; id++ {
		addr := fmt.Sprint("n", id)
		g.peers[uint64(id)] = addr
		backends[addr] = bufconn.Listen(2 << 20)
		frontends[addr] = bufconn.Listen(2 << 20)
		g.proxies[addr] = faultproxy.New(addr, int64(id))
		g.proxies[addr].Dialer = direct
	}
	var w sync.WaitGroup
	for id, addr := range g.peers {
		nctx, stop := context.WithCancel(ctx)
		g.stops[id] = stop
		w.Go(func() {
			if e := server.Serve(nctx, backends[addr], server.Config{FS: vfs.NewMem(), Peers: g.peers, ID: id, Data: "db", Dialer: direct, Tick: 12 * time.Millisecond, KV: kv.Options{SessionTTLMillis: ttl}}); e != nil {
				t.Error(e)
			}
		})
		w.Go(func() {
			if e := g.proxies[addr].Serve(ctx, frontends[addr]); e != nil {
				t.Error(e)
			}
		})
	}
	t.Cleanup(func() { cancel(); w.Wait() })
	return g
}
func (g *testSystem) open(t *testing.T, seed string) *client.Client {
	t.Helper()
	c, e := client.New(client.Options{Endpoints: []string{seed}, Dialer: g.dial, Attempt: 350 * time.Millisecond})
	check(t, e)
	t.Cleanup(func() { c.Close() })
	return c
}
func TestDiscoverFromFollowerAndFailOver(t *testing.T) {
	g := system(t, 3, 30000)
	c := g.open(t, "n1")
	ctx := g.ctx
	_, e := c.Register(ctx)
	check(t, e)
	st, e := c.Status(ctx)
	check(t, e)
	follower := g.open(t, g.peers[st.Leader%3+1])
	_, e = follower.Put(ctx, &pb.PutRequest{Key: []byte("x"), Value: []byte("once")})
	check(t, e)
	g.stops[st.Leader]()
	got, e := follower.Range(ctx, &pb.RangeRequest{Key: []byte("x")})
	check(t, e)
	if len(got.Kvs) != 1 || string(got.Kvs[0].Value) != "once" {
		t.Fatal(got)
	}
	newer, e := follower.Status(ctx)
	check(t, e)
	if newer.Leader == st.Leader {
		t.Fatal(newer)
	}
}
func TestLostReplyIsRetriedOnceWithSameIdentity(t *testing.T) {
	g := system(t, 1, 60000)
	c := g.open(t, "n1")
	ctx := g.ctx
	_, e := c.Register(ctx)
	check(t, e)
	_, e = g.proxies["n1"].Command("drop-next-reply")
	check(t, e)
	tx := &pb.TxnRequest{Success: []*pb.RequestOp{{Request: &pb.RequestOp_Put{Put: &pb.PutRequest{Key: []byte("counter"), Value: []byte("1")}}}}}
	r, e := c.Txn(ctx, tx)
	check(t, e)
	if !r.Succeeded || r.Revision != 1 || g.proxies["n1"].Stats().DroppedReplies != 1 {
		t.Fatal(r, g.proxies["n1"].Stats())
	}
	got, e := c.Range(ctx, &pb.RangeRequest{Key: []byte("counter")})
	check(t, e)
	if len(got.Kvs) != 1 || got.Kvs[0].Version != 1 || tx.Session != nil {
		t.Fatal(got, tx)
	}
}
func TestExpiredIsUnknownAndNeverReRegistered(t *testing.T) {
	g := system(t, 1, 60)
	c := g.open(t, "n1")
	ctx := g.ctx
	_, e := c.Register(ctx)
	check(t, e)
	before, e := c.Status(ctx)
	check(t, e)
	time.Sleep(90 * time.Millisecond)
	_, e = c.Put(ctx, &pb.PutRequest{Key: []byte("a")})
	if !errors.Is(e, client.ErrOutcomeUnknown) {
		t.Fatal(e)
	}
	_, e = c.Put(ctx, &pb.PutRequest{Key: []byte("b")})
	if !errors.Is(e, client.ErrOutcomeUnknown) {
		t.Fatal(e)
	}
	after, e := c.Status(ctx)
	check(t, e)
	if after.Revision != 0 || after.Applied != before.Applied+1 {
		t.Fatalf("%v -> %v", before, after)
	}
}
func TestConcurrentAckWatermark(t *testing.T) {
	g := system(t, 1, 60000)
	c := g.open(t, "n1")
	var wg sync.WaitGroup
	for i := range 48 {
		wg.Go(func() {
			_, e := c.Put(g.ctx, &pb.PutRequest{Key: []byte("x"), Value: []byte(fmt.Sprint(i))})
			if e != nil {
				t.Error(e)
			}
		})
	}
	wg.Wait()
	s := c.Session()
	if s.AckedSeq != 48 || s.Seq != 48 {
		t.Fatal(s)
	}
	r, e := c.Range(g.ctx, &pb.RangeRequest{Key: []byte("x")})
	check(t, e)
	if len(r.Kvs) != 1 || r.Kvs[0].Version != 48 {
		t.Fatal(r)
	}
}

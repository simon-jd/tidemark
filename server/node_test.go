package server

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/simon-jd/tidemark/kv"
	pb "github.com/simon-jd/tidemark/proto/tidemark/v1"
	"github.com/simon-jd/tidemark/raft"
	"github.com/simon-jd/tidemark/vfs"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/test/bufconn"
)

type cluster struct {
	t         *testing.T
	ctx       context.Context
	mu        sync.RWMutex
	peers     map[uint64]string
	listeners map[string]*bufconn.Listener
	disks     map[uint64]*vfs.Mem
	stop      map[uint64]context.CancelFunc
	done      map[uint64]chan error
	api       map[uint64]pb.KVClient
	admins    map[uint64]*Admin
	learners  []uint64
}

func check(t *testing.T, e error) {
	t.Helper()
	if e != nil {
		t.Fatal(e)
	}
}
func start(t *testing.T, n int, learners ...uint64) *cluster {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	g := &cluster{learners: learners, admins: map[uint64]*Admin{}, t: t, ctx: ctx, peers: map[uint64]string{}, listeners: map[string]*bufconn.Listener{}, disks: map[uint64]*vfs.Mem{}, stop: map[uint64]context.CancelFunc{}, done: map[uint64]chan error{}, api: map[uint64]pb.KVClient{}}
	for i := 1; i <= n; i++ {
		id := uint64(i)
		g.peers[id] = fmt.Sprintf("member-%d", i)
		g.disks[id] = vfs.NewMem()
	}
	t.Cleanup(func() {
		cancel()
		for id := range g.stop {
			g.halt(id)
		}
	})
	for id := uint64(1); id <= uint64(n); id++ {
		g.launch(id)
		c, e := grpc.NewClient("passthrough:///"+g.peers[id], grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithContextDialer(g.dial))
		check(t, e)
		t.Cleanup(func() { c.Close() })
		g.api[id] = pb.NewKVClient(c)
	}
	return g
}
func (g *cluster) dial(ctx context.Context, addr string) (net.Conn, error) {
	g.mu.RLock()
	l := g.listeners[addr]
	g.mu.RUnlock()
	if l == nil {
		return nil, errors.New("stopped")
	}
	return l.DialContext(ctx)
}
func (g *cluster) launch(id uint64) {
	ctx, cancel := context.WithCancel(g.ctx)
	l := bufconn.Listen(2 << 20)
	g.mu.Lock()
	g.listeners[g.peers[id]] = l
	g.mu.Unlock()
	done := make(chan error, 1)
	g.done[id] = done
	g.stop[id] = cancel
	g.admins[id] = new(Admin)
	c := Config{WatchBytes: 4096, Admin: g.admins[id], Learners: g.learners, ID: id, Data: "node", FS: g.disks[id], Peers: g.peers, Dialer: g.dial, Tick: 10 * time.Millisecond, KV: kv.Options{SessionTTLMillis: 60000}, SnapshotEntries: 12}
	go func() { done <- Serve(ctx, l, c) }()
}
func (g *cluster) halt(id uint64) {
	g.t.Helper()
	cancel := g.stop[id]
	if cancel == nil {
		return
	}
	cancel()
	select {
	case err := <-g.done[id]:
		check(g.t, err)
	case <-time.After(5 * time.Second):
		g.t.Fatal("node did not stop")
	}
	g.mu.Lock()
	delete(g.listeners, g.peers[id])
	g.mu.Unlock()
	delete(g.stop, id)
	g.disks[id].Crash()
}
func (g *cluster) leader() uint64 {
	g.t.Helper()
	for g.ctx.Err() == nil {
		for id := range g.stop {
			ctx, cancel := context.WithTimeout(g.ctx, 200*time.Millisecond)
			st, e := g.api[id].Status(ctx, &pb.StatusRequest{})
			cancel()
			if e == nil && st.Leader == id && st.Applied > 0 {
				return id
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	g.t.Fatal("no elected leader")
	return 0
}
func (g *cluster) register(leader uint64) uint64 {
	g.t.Helper()
	r, e := g.api[leader].RegisterSession(g.ctx, &pb.RegisterSessionRequest{})
	check(g.t, e)
	return r.ClientId
}
func (g *cluster) put(leader, client, seq uint64, value string) {
	g.t.Helper()
	_, e := g.api[leader].Put(g.ctx, &pb.PutRequest{Key: []byte("k"), Value: []byte(value), Session: &pb.Session{ClientId: client, Seq: seq, AckedSeq: seq - 1}})
	check(g.t, e)
}
func TestReplicatedReadAfterLeaderLoss(t *testing.T) {
	g := start(t, 3)
	lead := g.leader()
	id := g.register(lead)
	g.put(lead, id, 1, "before")
	tx := &pb.TxnRequest{Session: &pb.Session{ClientId: id, Seq: 2}, Compare: []*pb.Compare{{Key: []byte("k"), Target: pb.CompareTarget_VALUE, Value: []byte("before")}}, Success: []*pb.RequestOp{{Request: &pb.RequestOp_Put{Put: &pb.PutRequest{Key: []byte("k"), Value: []byte("after")}}}}}
	r, e := g.api[lead].Txn(g.ctx, tx)
	check(t, e)
	if !r.Succeeded || r.Revision != 2 {
		t.Fatal(r)
	}
	follower := lead%3 + 1
	var trailer metadata.MD
	if _, e = g.api[follower].Txn(g.ctx, tx, grpc.Trailer(&trailer)); e == nil || !strings.Contains(e.Error(), "NOT_LEADER") || len(trailer.Get("leader")) == 0 {
		t.Fatal(e, trailer)
	}
	g.halt(lead)
	next := g.leader()
	x, e := g.api[next].Range(g.ctx, &pb.RangeRequest{Key: []byte("k")})
	check(t, e)
	if len(x.Kvs) != 1 || string(x.Kvs[0].Value) != "after" || x.Kvs[0].Version != 2 {
		t.Fatal(x)
	}
	dup, e := g.api[next].Txn(g.ctx, tx)
	check(t, e)
	if !dup.Succeeded || dup.Revision != r.Revision {
		t.Fatal(dup)
	}
}
func TestCheckpointCatchupAndRestart(t *testing.T) {
	g := start(t, 3)
	lead := g.leader()
	id := g.register(lead)
	lag := lead%3 + 1
	g.halt(lag)
	for i := uint64(1); i <= 30; i++ {
		g.put(lead, id, i, fmt.Sprint(i))
	}
	snap, e := g.api[lead].Snapshot(g.ctx, &pb.SnapshotRequest{})
	check(t, e)
	g.put(lead, id, 31, "tail")
	g.launch(lag)
	for {
		if g.ctx.Err() != nil {
			t.Fatal("lagging follower did not install checkpoint")
		}
		s, e := g.api[lag].Status(g.ctx, &pb.StatusRequest{Hash: true})
		if e == nil && s.Revision == 31 && s.Snapshot >= snap.Index && s.ReceivedSnapshotBytes > 0 {
			latest, e := g.api[lead].Status(g.ctx, &pb.StatusRequest{Hash: true})
			check(t, e)
			if s.Hash != latest.Hash {
				t.Fatal(s, latest)
			}
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	for i := uint64(1); i <= 3; i++ {
		g.halt(i)
	}
	for i := uint64(1); i <= 3; i++ {
		g.launch(i)
	}
	v, e := g.api[g.leader()].Range(g.ctx, &pb.RangeRequest{Key: []byte("k")})
	check(t, e)
	if len(v.Kvs) != 1 || string(v.Kvs[0].Value) != "tail" {
		t.Fatal(v)
	}
}
func TestSingleNodeAndLeaseStream(t *testing.T) {
	g := start(t, 1)
	lead := g.leader()
	id := g.register(lead)
	lease, e := g.api[lead].LeaseGrant(g.ctx, &pb.LeaseGrantRequest{Session: &pb.Session{ClientId: id, Seq: 1}, TtlMs: 200})
	check(t, e)
	_, e = g.api[lead].Put(g.ctx, &pb.PutRequest{Key: []byte("own"), Value: []byte("x"), Lease: lease.Id, Session: &pb.Session{ClientId: id, Seq: 2}})
	check(t, e)
	stream, e := g.api[lead].LeaseKeepAlive(g.ctx)
	check(t, e)
	for range 3 {
		time.Sleep(80 * time.Millisecond)
		check(t, stream.Send(&pb.LeaseKeepAliveRequest{Id: lease.Id}))
		keep, e := stream.Recv()
		check(t, e)
		if keep.TtlMs != 200 {
			t.Fatal(keep)
		}
	}
	check(t, stream.CloseSend())
	read := func() int {
		v, e := g.api[lead].Range(g.ctx, &pb.RangeRequest{Key: []byte("own")})
		check(t, e)
		return len(v.Kvs)
	}
	if read() != 1 {
		t.Fatal("key expired early")
	}
	deadline := time.Now().Add(time.Second)
	for read() != 0 {
		if time.Now().After(deadline) {
			t.Fatal("lease not revoked")
		}
		time.Sleep(20 * time.Millisecond)
	}
	if _, e := g.api[lead].Put(g.ctx, &pb.PutRequest{Key: []byte("x")}); e == nil {
		t.Fatal("missing session accepted")
	}
}
func TestDurabilityFailureStopsServing(t *testing.T) {
	var failed atomic.Bool
	diskErr := errors.New("simulated storage failure")
	fs := vfs.NewFault(vfs.NewMem(), func(op, path string) error {
		if op == "sync" && failed.Load() {
			return diskErr
		}
		return nil
	})
	l := bufconn.Listen(1 << 20)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- Serve(ctx, l, Config{ID: 1, FS: fs, Data: "db", Peers: map[uint64]string{1: "one"}, Tick: 5 * time.Millisecond})
	}()
	c, e := grpc.NewClient("passthrough:///one", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return l.DialContext(ctx) }))
	check(t, e)
	defer c.Close()
	api := pb.NewKVClient(c)
	for {
		st, e := api.Status(ctx, &pb.StatusRequest{})
		check(t, e)
		if st.Applied > 0 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	failed.Store(true)
	if _, err := api.RegisterSession(ctx, &pb.RegisterSessionRequest{}); err == nil {
		t.Fatal("acknowledged failed sync")
	}
	if e := <-done; !errors.Is(e, diskErr) {
		t.Fatal(e)
	}
}

func TestSnapshotTransferIsSingleFlightPerPeer(t *testing.T) {
	link := &peerLink{snap: make(chan raft.Message, 1)}
	transport := &transport{links: map[uint64]*peerLink{2: link}}
	m := raft.Message{Type: raft.MsgSnap, From: 1, To: 2, Snapshot: &raft.Snapshot{Index: 7, Term: 2}}
	transport.send(m)
	<-link.snap // the upload is consuming the slot but has not finished
	transport.send(m)
	if len(link.snap) != 0 {
		t.Fatal("duplicate snapshot queued while streaming")
	}
}

func TestAdminChangesAndSnapshotRestore(t *testing.T) {
	g := start(t, 4, 4)
	leader := g.leader()
	if leader == 4 {
		t.Fatal("learner won election")
	}
	change := func(operation raft.ConfigChangeType) {
		t.Helper()
		for g.ctx.Err() == nil {
			leader = g.leader()
			e := g.admins[leader].Change(g.ctx, raft.ConfigChange{Type: operation, ID: 4})
			if e == nil {
				return
			}
			if !errors.Is(e, raft.ErrLearnerBehind) && !errors.Is(e, raft.ErrConfigPending) && !errors.Is(e, raft.ErrNotLeader) {
				t.Fatal(e)
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatal(g.ctx.Err())
	}
	membership := func(id uint64, count int, learner bool) {
		t.Helper()
		for g.ctx.Err() == nil {
			m, e := g.api[id].MemberList(g.ctx, &pb.MemberListRequest{})
			if e == nil && len(m.Members) == count && (count == 3 || m.Members[count-1].Id == 4 && m.Members[count-1].Learner == learner) {
				return
			}
			time.Sleep(15 * time.Millisecond)
		}
		t.Fatal("membership did not converge")
	}
	membership(leader, 4, true)
	if e := g.admins[leader].Change(g.ctx, raft.ConfigChange{Type: raft.AddLearner, ID: 5}); !errors.Is(e, raft.ErrInvalidPeer) {
		t.Fatal("unroutable id", e)
	}
	change(raft.PromoteLearner)
	membership(leader, 4, false)
	change(raft.RemoveMember)
	membership(leader, 3, false)
	change(raft.AddLearner)
	membership(leader, 4, true)
	change(raft.PromoteLearner)
	membership(4, 4, false)
	_, e := g.api[4].Snapshot(g.ctx, &pb.SnapshotRequest{})
	check(t, e)
	g.halt(4)
	g.launch(4)
	membership(4, 4, false)
}

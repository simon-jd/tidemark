package server

import (
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"time"

	pb "github.com/simon-jd/tidemark/proto/tidemark/v1"
	"github.com/simon-jd/tidemark/raft"
	"github.com/simon-jd/tidemark/raftlog"
	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// Only the owner writes response. With directed routes each ordinary reply
// uses the reverse peer's proxy. Otherwise it shares the incoming RPC.
type envelope struct {
	message  raft.Message
	staging  string
	inline   bool
	response *pb.RaftMessage
	finished chan error
}

func (e *envelope) take(m raft.Message) bool {
	if !e.inline || e.response != nil || e.message.From != m.To {
		return false
	}
	switch m.Type {
	case raft.MsgVoteResp, raft.MsgPreVoteResp, raft.MsgAppResp, raft.MsgHeartbeatResp, raft.MsgSnapResp:
		e.response = m.Proto()
		return true
	}
	return false
}
func (e *envelope) done(err error) {
	if e.finished != nil {
		e.finished <- err
	}
}

type peerLink struct {
	uploading  atomic.Bool
	conn       *grpc.ClientConn
	client     pb.RaftClient
	send, snap chan raft.Message
}
type transport struct {
	n      *node
	ctx    context.Context
	cancel context.CancelFunc
	links  map[uint64]*peerLink
	wg     sync.WaitGroup
}

func (n *node) connect() (*transport, error) {
	ctx, cancel := context.WithCancel(n.ctx)
	t := &transport{ctx: ctx, cancel: cancel, n: n, links: map[uint64]*peerLink{}}
	opts := []grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithConnectParams(grpc.ConnectParams{Backoff: backoff.Config{BaseDelay: 30 * time.Millisecond, Multiplier: 1.5, Jitter: 0.2, MaxDelay: 350 * time.Millisecond}, MinConnectTimeout: time.Second}),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(MaxRPCBytes), grpc.MaxCallSendMsgSize(MaxRPCBytes)),
	}
	if n.config.Dialer != nil {
		opts = append(opts, grpc.WithContextDialer(n.config.Dialer))
	}
	for id, addr := range n.config.Peers {
		if id == n.config.ID {
			continue
		}
		if route := n.config.Routes[id]; route != "" {
			addr = route
		}
		cc, e := grpc.NewClient("passthrough:///"+addr, opts...)
		if e != nil {
			t.close()
			return nil, e
		}
		t.links[id] = &peerLink{conn: cc, client: pb.NewRaftClient(cc), send: make(chan raft.Message, 128), snap: make(chan raft.Message, 1)}
	}
	for _, l := range t.links {
		t.wg.Go(func() { t.messages(l) })
		t.wg.Go(func() { t.snapshots(l) })
	}
	return t, nil
}
func (t *transport) close() {
	t.cancel()
	for _, l := range t.links {
		l.conn.Close()
	}
	t.wg.Wait()
}
func (t *transport) send(m raft.Message) {
	l := t.links[m.To]
	if l == nil {
		return
	}
	queue := l.send
	if m.Type == raft.MsgSnap {
		if !l.uploading.CompareAndSwap(false, true) {
			return
		}
		queue = l.snap
	}
	// Deliberately lossy at saturation. The Raft heartbeat and progress
	// timers own all replication retries, including failed snapshot streams.
	select {
	case queue <- m:
	default:
		if m.Type == raft.MsgSnap {
			l.uploading.Store(false)
		}
	}
}
func (t *transport) route(m *pb.RaftMessage) {
	if m == nil {
		return
	}
	e := &envelope{message: raft.FromProto(m)}
	if e.message.To != t.n.config.ID || e.message.Type == raft.MsgSnap {
		return
	}
	select {
	case t.n.messages <- e:
	case <-t.ctx.Done():
	}
}
func (t *transport) messages(l *peerLink) {
	var stream grpc.BidiStreamingClient[pb.RaftMessage, pb.RaftMessage]
	var cancel context.CancelFunc
	defer func() {
		if cancel != nil {
			cancel()
		}
	}()
	for {
		select {
		case <-t.ctx.Done():
			return
		case m := <-l.send:
			if stream == nil {
				var ctx context.Context
				ctx, cancel = context.WithCancel(t.ctx)
				next, e := l.client.Stream(ctx)
				if e != nil {
					cancel()
					continue
				}
				stream = next
				stop := cancel
				t.wg.Go(func() {
					defer stop()
					for {
						v, err := next.Recv()
						if err != nil {
							return
						}
						t.route(v)
					}
				})
			}
			if e := stream.Send(m.Proto()); e != nil {
				cancel()
				stream = nil
			}
		}
	}
}
func (t *transport) snapshots(l *peerLink) {
	for {
		select {
		case <-t.ctx.Done():
			return
		case m := <-l.snap:
			t.sendSnapshot(l, m)
			l.uploading.Store(false)
		}
	}
}
func (t *transport) sendSnapshot(l *peerLink, m raft.Message) {
	if m.Snapshot == nil {
		return
	}
	d := t.n.disk
	release, ok := d.pin(m.Snapshot.Index)
	if !ok {
		return
	}
	defer release()
	ctx, cancel := context.WithTimeout(t.ctx, 5*time.Minute)
	defer cancel()
	stream, err := l.client.InstallSnapshot(ctx)
	if err != nil {
		return
	}
	_, err = raftlog.SendSnapshot(d.c.FS, d.image(m.Snapshot.Index), m, stream.Send)
	if err != nil {
		return
	}
	r, err := stream.CloseAndRecv()
	if err == nil {
		t.route(r)
	}
}

func (n *node) receive(ctx context.Context, e *envelope) error {
	if e.message.To != n.config.ID || e.message.From == n.config.ID || n.config.Peers[e.message.From] == "" {
		return status.Error(codes.InvalidArgument, "unexpected peer")
	}
	e.finished = make(chan error, 1)
	select {
	case n.messages <- e:
	case <-ctx.Done():
		return ctx.Err()
	case <-n.ctx.Done():
		return status.Error(codes.Unavailable, "node stopped")
	}
	// Do not release a staging directory while the owner can still need it.
	select {
	case err := <-e.finished:
		return err
	case <-n.ctx.Done():
		return status.Error(codes.Unavailable, "node stopped")
	}
}
func (n *node) Stream(stream grpc.BidiStreamingServer[pb.RaftMessage, pb.RaftMessage]) error {
	for {
		p, err := stream.Recv()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		m := raft.FromProto(p)
		if m.Type == raft.MsgSnap || m.Snapshot != nil {
			return status.Error(codes.InvalidArgument, "use InstallSnapshot")
		}
		req := &envelope{message: m, inline: len(n.config.Routes) == 0}
		if e := n.receive(stream.Context(), req); e != nil {
			return e
		}
		if req.response != nil {
			if err := stream.Send(req.response); err != nil {
				return err
			}
		}
	}
}
func (n *node) InstallSnapshot(stream grpc.ClientStreamingServer[pb.SnapshotChunk, pb.RaftMessage]) error {
	dir := n.disk.dir("incoming", n.incoming.Add(1))
	defer func() {
		if err := removeDir(n.config.FS, dir); err != nil {
			n.fail(err)
		}
	}()
	m, total, e := raftlog.ReceiveSnapshot(n.config.FS, dir, stream.Recv)
	if e != nil {
		if !errors.Is(e, io.ErrUnexpectedEOF) && !errors.Is(e, raftlog.ErrCorrupt) && !errors.Is(e, raft.ErrInvalidMessage) && !errors.Is(e, context.Canceled) && !errors.Is(e, context.DeadlineExceeded) && status.Code(e) == codes.Unknown {
			n.fail(e)
		}
		return e
	}
	req := &envelope{message: m, inline: true, staging: dir}
	if err := n.receive(stream.Context(), req); err != nil {
		return err
	}
	if req.response == nil {
		return status.Error(codes.Aborted, "no snapshot response")
	}
	if !req.response.Reject {
		n.received.Add(total)
	}
	return stream.SendAndClose(req.response)
}

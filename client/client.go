// Package client provides a retrying client for a trusted Tidemark cluster.
// A Client is safe for concurrent use. It owns one session. When that session
// expires, reconcile any unknown writes before starting a new Client.
package client

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"time"

	pb "github.com/simon-jd/tidemark/proto/tidemark/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

var (
	ErrOutcomeUnknown = errors.New("write outcome unknown")
	ErrClosed         = errors.New("client closed")
)

type Options struct {
	Endpoints []string
	Attempt   time.Duration // timeout of one RPC; the caller controls the total deadline
	Dialer    func(context.Context, string) (net.Conn, error)
	// OnTransportRetry may be called concurrently. Logical retries keep their original identity.
	OnTransportRetry func()
}

type Client struct {
	opts               Options
	mu                 sync.Mutex
	endpoints          []string
	conns              map[string]*grpc.ClientConn
	preferred          string
	closed, discovered bool
	registering        chan struct{}
	registration       *pb.RegisterSessionResponse
	seq, acked         uint64
	done               map[uint64]bool
	expired            error
}

func New(opts Options) (*Client, error) {
	if opts.Attempt <= 0 {
		opts.Attempt = time.Second
	}
	c := &Client{opts: opts, conns: map[string]*grpc.ClientConn{}, done: map[uint64]bool{}}
	for _, ep := range opts.Endpoints {
		if strings.TrimSpace(ep) == "" {
			return nil, errors.New("empty endpoint")
		}
		c.add(ep)
	}
	if len(c.endpoints) == 0 {
		return nil, errors.New("no endpoints")
	}
	return c, nil
}

func (c *Client) add(ep string) {
	if ep == "" {
		return
	}
	for _, a := range c.endpoints {
		if a == ep {
			return
		}
	}
	c.endpoints = append(c.endpoints, ep)
}

func (c *Client) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil
	}
	c.closed = true
	var e error
	for _, conn := range c.conns {
		e = errors.Join(e, conn.Close())
	}
	return e
}

func (c *Client) pick(hint string, seen map[string]bool) (string, pb.KVClient, bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return "", nil, false, ErrClosed
	}
	c.add(hint)
	addr := hint
	if addr == "" || seen[addr] {
		addr = c.preferred
	}
	if addr == "" || seen[addr] {
		addr = ""
		for _, ep := range c.endpoints {
			if !seen[ep] {
				addr = ep
				break
			}
		}
	}
	if addr == "" {
		return "", nil, false, nil
	}
	conn := c.conns[addr]
	if conn == nil {
		opts := []grpc.DialOption{
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithConnectParams(grpc.ConnectParams{Backoff: backoff.Config{BaseDelay: 30 * time.Millisecond, Multiplier: 1.5, Jitter: .2, MaxDelay: 350 * time.Millisecond}, MinConnectTimeout: time.Second}),
			grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(64<<20), grpc.MaxCallSendMsgSize(64<<20)),
		}
		if c.opts.Dialer != nil {
			opts = append(opts, grpc.WithContextDialer(c.opts.Dialer))
		}
		var e error
		conn, e = grpc.NewClient("passthrough:///"+addr, opts...)
		if e != nil {
			return "", nil, false, e
		}
		c.conns[addr] = conn
	}
	return addr, pb.NewKVClient(conn), !c.discovered, nil
}

func (c *Client) learn(list *pb.MemberListResponse) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	hint := ""
	for _, m := range list.Members {
		c.add(m.Endpoint)
		if m.Id == list.Leader {
			hint = m.Endpoint
		}
	}
	if hint != "" {
		c.preferred = hint
	}
	c.discovered = true
	return hint
}

type rpc[T any] func(context.Context, pb.KVClient, grpc.CallOption) (*T, error)

func call[T any](ctx context.Context, c *Client, leader bool, f rpc[T]) (*T, error) {
	seen := map[string]bool{}
	hint := ""
	pause := 5 * time.Millisecond
	for {
		if e := ctx.Err(); e != nil {
			return nil, e
		}
		addr, api, discover, e := c.pick(hint, seen)
		if e != nil {
			return nil, e
		}
		if addr == "" {
			clear(seen)
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(pause):
			}
			pause = min(pause*2, 100*time.Millisecond)
			continue
		}
		seen[addr] = true
		hint = ""
		if discover && leader {
			sub, cancel := context.WithTimeout(ctx, c.opts.Attempt)
			members, e := api.MemberList(sub, &pb.MemberListRequest{})
			cancel()
			if e != nil {
				continue
			}
			hint = c.learn(members)
			if hint != "" && hint != addr && !seen[hint] {
				delete(seen, addr)
				continue
			}
		}
		sub, cancel := context.WithTimeout(ctx, c.opts.Attempt)
		var trailers metadata.MD
		res, e := f(sub, api, grpc.Trailer(&trailers))
		cancel()
		if e == nil {
			if leader {
				c.mu.Lock()
				c.preferred = addr
				c.mu.Unlock()
			}
			return res, nil
		}
		st := status.Convert(e)
		switch st.Code() {
		case codes.Aborted:
			return nil, fmt.Errorf("%w: %w", ErrOutcomeUnknown, e)
		case codes.FailedPrecondition:
			if !strings.HasPrefix(st.Message(), "NOT_LEADER ") {
				return nil, e
			}
			if vals := trailers.Get("leader"); len(vals) > 0 {
				hint = vals[0]
			} else if fields := strings.Fields(st.Message()); len(fields) == 3 {
				hint = fields[2]
			}
		case codes.Unavailable, codes.DeadlineExceeded, codes.Canceled:
			if c.opts.OnTransportRetry != nil {
				c.opts.OnTransportRetry()
			}
		default:
			if !errors.Is(e, context.DeadlineExceeded) && !errors.Is(e, context.Canceled) {
				return nil, e
			}
		}
	}
}

// Register is idempotent within a Client. Concurrent callers may abandon their
// wait independently. A lost registration response may leave an unused session.
func (c *Client) Register(ctx context.Context) (*pb.RegisterSessionResponse, error) {
	for {
		c.mu.Lock()
		if c.closed {
			c.mu.Unlock()
			return nil, ErrClosed
		}
		if c.expired != nil {
			e := c.expired
			c.mu.Unlock()
			return nil, e
		}
		if c.registration != nil {
			r := proto.CloneOf(c.registration)
			c.mu.Unlock()
			return r, nil
		}
		if wait := c.registering; wait != nil {
			c.mu.Unlock()
			select {
			case <-wait:
				continue
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		c.registering = make(chan struct{})
		c.mu.Unlock()
		r, e := call(ctx, c, true, func(ctx context.Context, a pb.KVClient, opt grpc.CallOption) (*pb.RegisterSessionResponse, error) {
			return a.RegisterSession(ctx, &pb.RegisterSessionRequest{}, opt)
		})
		c.mu.Lock()
		if e == nil {
			c.registration = proto.CloneOf(r)
		}
		close(c.registering)
		c.registering = nil
		c.mu.Unlock()
		return r, e
	}
}

func (c *Client) Session() *pb.Session {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.identity()
}
func (c *Client) identity() *pb.Session {
	return &pb.Session{ClientId: c.registration.GetClientId(), Seq: c.seq, AckedSeq: c.acked}
}

func mutate[T any](ctx context.Context, c *Client, build func(*pb.Session) rpc[T]) (*T, error) {
	if _, e := c.Register(ctx); e != nil {
		return nil, e
	}
	c.mu.Lock()
	if c.expired != nil {
		e := c.expired
		c.mu.Unlock()
		return nil, e
	}
	c.seq++
	s := c.identity()
	c.mu.Unlock()
	// Allocate and attach the identity once. Each attempt sends the same payload.
	r, e := call(ctx, c, true, build(s))
	c.mu.Lock()
	defer c.mu.Unlock()
	if errors.Is(e, ErrOutcomeUnknown) {
		c.expired = e
		return nil, e
	}
	if errors.Is(e, context.Canceled) || errors.Is(e, context.DeadlineExceeded) || errors.Is(e, ErrClosed) {
		return nil, fmt.Errorf("%w: %w", ErrOutcomeUnknown, e)
	}
	// Out-of-order completions cannot retire replies of still-pending calls.
	c.done[s.Seq] = true
	for c.done[c.acked+1] {
		c.acked++
		delete(c.done, c.acked)
	}
	return r, e
}

func (c *Client) Range(ctx context.Context, r *pb.RangeRequest) (*pb.RangeResponse, error) {
	return call(ctx, c, !r.Serializable, func(ctx context.Context, a pb.KVClient, opt grpc.CallOption) (*pb.RangeResponse, error) {
		return a.Range(ctx, r, opt)
	})
}

func (c *Client) Put(ctx context.Context, r *pb.PutRequest) (*pb.PutResponse, error) {
	return mutate(ctx, c, func(s *pb.Session) rpc[pb.PutResponse] {
		req := proto.CloneOf(r)
		req.Session = s
		return func(ctx context.Context, a pb.KVClient, opt grpc.CallOption) (*pb.PutResponse, error) {
			return a.Put(ctx, req, opt)
		}
	})
}

func (c *Client) DeleteRange(ctx context.Context, r *pb.DeleteRangeRequest) (*pb.DeleteRangeResponse, error) {
	return mutate(ctx, c, func(s *pb.Session) rpc[pb.DeleteRangeResponse] {
		req := proto.CloneOf(r)
		req.Session = s
		return func(ctx context.Context, a pb.KVClient, opt grpc.CallOption) (*pb.DeleteRangeResponse, error) {
			return a.DeleteRange(ctx, req, opt)
		}
	})
}

func (c *Client) Txn(ctx context.Context, r *pb.TxnRequest) (*pb.TxnResponse, error) {
	return mutate(ctx, c, func(s *pb.Session) rpc[pb.TxnResponse] {
		req := proto.CloneOf(r)
		req.Session = s
		return func(ctx context.Context, a pb.KVClient, opt grpc.CallOption) (*pb.TxnResponse, error) {
			return a.Txn(ctx, req, opt)
		}
	})
}

func (c *Client) LeaseGrant(ctx context.Context, ttlMillis uint64) (*pb.LeaseGrantResponse, error) {
	return mutate(ctx, c, func(s *pb.Session) rpc[pb.LeaseGrantResponse] {
		req := &pb.LeaseGrantRequest{TtlMs: ttlMillis, Session: s}
		return func(ctx context.Context, a pb.KVClient, opt grpc.CallOption) (*pb.LeaseGrantResponse, error) {
			return a.LeaseGrant(ctx, req, opt)
		}
	})
}

func (c *Client) LeaseRevoke(ctx context.Context, id uint64) (*pb.LeaseRevokeResponse, error) {
	return mutate(ctx, c, func(s *pb.Session) rpc[pb.LeaseRevokeResponse] {
		req := &pb.LeaseRevokeRequest{Id: id, Session: s}
		return func(ctx context.Context, a pb.KVClient, opt grpc.CallOption) (*pb.LeaseRevokeResponse, error) {
			return a.LeaseRevoke(ctx, req, opt)
		}
	})
}

// KeepAlive exchanges one message over the bidirectional RPC.
func (c *Client) KeepAlive(ctx context.Context, id uint64) (*pb.LeaseKeepAliveResponse, error) {
	return call(ctx, c, true, func(ctx context.Context, a pb.KVClient, opt grpc.CallOption) (*pb.LeaseKeepAliveResponse, error) {
		stream, e := a.LeaseKeepAlive(ctx, opt)
		if e != nil {
			return nil, e
		}
		if e = stream.Send(&pb.LeaseKeepAliveRequest{Id: id}); e != nil {
			return nil, e
		}
		_ = stream.CloseSend()
		return stream.Recv()
	})
}

func (c *Client) Status(ctx context.Context) (*pb.StatusResponse, error) {
	return call(ctx, c, false, func(ctx context.Context, a pb.KVClient, opt grpc.CallOption) (*pb.StatusResponse, error) {
		return a.Status(ctx, &pb.StatusRequest{}, opt)
	})
}
func (c *Client) Members(ctx context.Context) (*pb.MemberListResponse, error) {
	r, e := call(ctx, c, false, func(ctx context.Context, a pb.KVClient, opt grpc.CallOption) (*pb.MemberListResponse, error) {
		return a.MemberList(ctx, &pb.MemberListRequest{}, opt)
	})
	if e == nil {
		c.learn(r)
	}
	return r, e
}
func (c *Client) TransferLeader(ctx context.Context, id uint64) (*pb.TransferLeaderResponse, error) {
	return call(ctx, c, true, func(ctx context.Context, a pb.KVClient, opt grpc.CallOption) (*pb.TransferLeaderResponse, error) {
		return a.TransferLeader(ctx, &pb.TransferLeaderRequest{Id: id}, opt)
	})
}
func (c *Client) Snapshot(ctx context.Context) (*pb.SnapshotResponse, error) {
	return call(ctx, c, false, func(ctx context.Context, a pb.KVClient, opt grpc.CallOption) (*pb.SnapshotResponse, error) {
		return a.Snapshot(ctx, &pb.SnapshotRequest{}, opt)
	})
}

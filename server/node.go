package server

import (
	"context"
	"encoding/binary"
	"errors"
	"math/rand/v2"
	"net"
	"sync/atomic"
	"time"

	"github.com/simon-jd/tidemark/kv"
	pb "github.com/simon-jd/tidemark/proto/tidemark/v1"
	watchpb "github.com/simon-jd/tidemark/proto/tidemark/watch/v1"
	"github.com/simon-jd/tidemark/raft"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// Only the event loop enters core and disk.db. RPC handlers own their
// requests until handoff. The only shared disk objects are pinned images.
type node struct {
	pb.UnimplementedKVServer
	pb.UnimplementedRaftServer
	ctx          context.Context
	config       Config
	disk         *storage
	feed         *feed
	core         *raft.Node
	net          *transport
	calls        chan *call
	messages     chan *envelope
	fatal        chan error
	proposals    map[uint64]proposal
	pendingReads map[uint64]*call
	readSeq      uint64
	leaseTerm    uint64
	leases       kv.LeaseClock
	start        time.Time
	incoming     atomic.Uint64
	received     atomic.Uint64
}
type proposal struct {
	term   uint64
	client *call
}
type call struct {
	ctx context.Context
	req any
	out chan answer
}
type answer struct {
	v      any
	err    error
	leader uint64
}

func Serve(parent context.Context, lis net.Listener, c Config) (err error) {
	if err = c.defaults(); err != nil {
		return err
	}
	var changes *feed
	if c.WatchBytes > 0 {
		changes = newFeed(c.WatchBytes)
		c.KV.Observe = changes.append
	}
	disk, e := openStorage(c)
	if e != nil {
		return e
	}
	defer func() { err = errors.Join(err, disk.close()) }()
	h, entries, snap := disk.log.State()
	core, e := raft.New(raft.Config{ID: c.ID, Seed: rand.Uint64(), Peers: c.voters(), Learners: c.Learners, KnownPeers: c.ids(), HardState: h, Entries: entries, Snapshot: snap, Applied: disk.db.Applied()})
	if e != nil {
		return e
	}
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	n := &node{feed: changes, ctx: ctx, config: c, core: core, disk: disk, calls: make(chan *call, 1024), messages: make(chan *envelope, 1024), fatal: make(chan error, 1), start: time.Now(), proposals: map[uint64]proposal{}, pendingReads: map[uint64]*call{}}
	n.net, e = n.connect()
	if e != nil {
		return e
	}
	defer n.net.close()
	server := grpc.NewServer(grpc.WaitForHandlers(true), grpc.MaxRecvMsgSize(MaxRPCBytes), grpc.MaxSendMsgSize(MaxRPCBytes))
	pb.RegisterKVServer(server, n)
	pb.RegisterRaftServer(server, n)
	if changes != nil {
		changes.reset(disk.db.Revision())
		watchpb.RegisterChangeFeedServer(server, changes)
	}
	go func() {
		if e := server.Serve(lis); e != nil {
			n.fail(e)
		}
	}()
	if c.Admin != nil {
		c.Admin.owner.Store(n)
		defer c.Admin.owner.CompareAndSwap(n, nil)
	}
	err = n.run()
	cancel()
	server.Stop()
	return err
}
func (n *node) fail(err error) {
	select {
	case n.fatal <- err:
	default:
	}
}
func (n *node) millis() uint64 { return uint64(time.Since(n.start).Milliseconds()) }
func (n *node) run() error {
	tick := time.NewTicker(n.config.Tick)
	defer tick.Stop()
	if e := n.drain(nil); e != nil {
		return e
	}
	for {
		var src *envelope
		select {
		case <-n.ctx.Done():
			return nil
		case e := <-n.fatal:
			return e
		case <-tick.C:
			if e := n.disk.db.Err(); e != nil {
				return e
			}
			if e := n.disk.gc(); e != nil {
				return e
			}
			n.core.Tick()
			n.expireLeases()
		case msg := <-n.messages:
			src = msg
			if e := n.core.Step(src.message); e != nil {
				if errors.Is(e, raft.ErrCommittedConflict) {
					return e
				}
				src.done(e)
				continue
			}
		case q := <-n.calls:
			// Group the already queued calls. Never delay an isolated call to
			// manufacture a larger batch or let a busy producer starve ticks.
			count := min(n.config.MaxBatch-1, len(n.calls))
			if e := n.accept(q); e != nil {
				return e
			}
			for range count {
				if e := n.accept(<-n.calls); e != nil {
					return e
				}
			}
		}
		if err := n.drain(src); err != nil {
			return err
		}
		if src != nil {
			src.done(nil)
		}
	}
}
func (n *node) drain(src *envelope) error {
	for {
		r, ok := n.core.Ready()
		if !ok {
			break
		}
		// Immediate contains replication traffic only. A follower response
		// cannot leave this loop until Save has passed every durability barrier.
		for _, m := range r.Immediate {
			n.net.send(m)
		}
		path := ""
		if src != nil {
			path = src.staging
		}
		if err := n.disk.save(r, path); err != nil {
			return err
		}
		if r.Snapshot != nil && n.feed != nil {
			n.feed.reset(n.disk.db.Revision())
		}
		for _, m := range r.Messages {
			if src == nil || !src.take(m) {
				n.net.send(m)
			}
		}
		var appliedChange *call
		for _, entry := range r.CommittedEntries {
			if entry.Kind == raft.EntryConfig {
				if p, ok := n.proposals[entry.Index]; ok && p.term == entry.Term {
					appliedChange = p.client
					delete(n.proposals, entry.Index)
				}
			}
			if err := n.apply(entry); err != nil {
				return err
			}
		}
		if e := n.updateLeadership(); e != nil {
			return e
		}
		for _, read := range r.ReadStates {
			id := binary.BigEndian.Uint64(read.Context)
			q := n.pendingReads[id]
			delete(n.pendingReads, id)
			if q == nil {
				continue
			}
			if read.Err != nil {
				n.reject(q)
				continue
			}
			if read.Index > n.disk.db.Applied() {
				return errors.New("ReadIndex ahead of application")
			}
			if e := n.finishRead(q); e != nil {
				return e
			}
		}
		n.core.Advance(r)
		if appliedChange != nil {
			appliedChange.reply(&struct{}{}, nil)
		}
	}
	if err := n.updateLeadership(); err != nil {
		return err
	}
	d := n.disk
	if d.db.Applied()-d.current >= n.config.SnapshotEntries || d.bytes >= n.config.SnapshotBytes {
		_, err := d.compact(n.core)
		return err
	}
	return nil
}
func (n *node) updateLeadership() error {
	st := n.core.Status()
	if st.Role != raft.Leader {
		n.leaseTerm = 0
		for i, p := range n.proposals {
			n.reject(p.client)
			delete(n.proposals, i)
		}
		for i, q := range n.pendingReads {
			n.reject(q)
			delete(n.pendingReads, i)
		}
		return nil
	}
	if n.leaseTerm != st.Term {
		// An inherited expiration may be waiting in the uncommitted suffix.
		// Finish applying the new-term barrier before granting fresh lifetimes.
		at := n.disk.db.Applied()
		if term, ok := n.core.Term(at); ok && term == st.Term {
			leases, e := n.disk.db.Leases()
			if e != nil {
				return e
			}
			n.leases.Reset(n.millis(), leases)
			n.leaseTerm = st.Term
		}
	}
	return nil
}
func (n *node) expireLeases() {
	st := n.core.Status()
	if st.Role != raft.Leader || n.leaseTerm != st.Term {
		return
	}
	for _, id := range n.leases.Due(n.millis()) {
		data, _ := proto.Marshal(&pb.Command{TimestampMs: uint64(time.Now().UnixMilli()), Operation: &pb.Command_ExpireLease{ExpireLease: id}})
		if err := n.core.Propose(data); err != nil {
			n.leases.Retry(id)
		}
	}
}
func (n *node) apply(e raft.Entry) error {
	data := e.Data
	if e.Kind != raft.EntryNormal {
		data = nil
	}
	r, err := n.disk.db.Apply(e.Index, data)
	if err != nil {
		return err
	}
	n.disk.bytes += uint64(len(data))
	if n.leaseTerm == e.Term {
		if l := r.GetGrant(); l != nil && l.Id == e.Index {
			n.leases.Grant(l.Id, l.TtlMs, n.millis())
		}
		if r.GetRevoke() != nil {
			c := new(pb.Command)
			if err := proto.Unmarshal(data, c); err != nil {
				return err
			}
			n.leases.Remove(max(c.GetExpireLease(), c.GetRevoke().GetId()))
		}
	}
	if pending, ok := n.proposals[e.Index]; ok {
		delete(n.proposals, e.Index)
		if pending.term != e.Term {
			n.reject(pending.client)
		} else {
			n.completeWrite(pending.client, r)
		}
	}
	return nil
}
func (q *call) reply(v any, e error) { q.out <- answer{v: v, err: e} }
func (n *node) reject(q *call) {
	id := n.core.Status().Leader
	// A trailing space in grpc-message can cause HTTP/2 clients to discard
	// the entire field. During an election there is no address to append.
	if id == 0 {
		q.reply(nil, status.Error(codes.FailedPrecondition, "NOT_LEADER 0"))
		return
	}
	q.out <- answer{err: status.Errorf(codes.FailedPrecondition, "NOT_LEADER %d %s", id, n.config.Peers[id]), leader: id}
}
func (n *node) accept(q *call) error {
	if q.ctx.Err() != nil {
		return nil
	}
	st := n.core.Status()
	d := n.disk
	switch r := q.req.(type) {
	case *pb.StatusRequest:
		var hash string
		if r.Hash {
			var err error
			hash, err = d.db.Hash()
			if err != nil {
				return err
			}
		}
		q.reply(&pb.StatusResponse{Id: st.ID, Leader: st.Leader, LeaderEndpoint: n.config.Peers[st.Leader], Role: st.Role.String(), Term: st.Term, Commit: st.Commit, Applied: d.db.Applied(), Revision: d.db.Revision(), Snapshot: d.current, Hash: hash, ReceivedSnapshotBytes: n.received.Load(), LastIndex: st.LastIndex}, nil)
		return nil
	case *pb.MemberListRequest:
		q.reply(n.members(), nil)
		return nil
	case raft.ConfigChange:
		n.change(q, r)
		return nil
	case *pb.SnapshotRequest:
		meta, err := d.compact(n.core)
		if errors.Is(err, raft.ErrCompact) {
			q.reply(nil, status.Error(codes.Unavailable, err.Error()))
			return nil
		}
		if err != nil {
			return err
		}
		q.reply(&pb.SnapshotResponse{Index: meta.Index, Term: meta.Term}, nil)
		return nil
	case *pb.RangeRequest:
		if r.Serializable {
			return n.finishRead(q)
		}
	}
	if st.Role != raft.Leader {
		n.reject(q)
		return nil
	}
	switch r := q.req.(type) {
	case *pb.TransferLeaderRequest:
		if err := n.core.TransferLeader(r.Id); err != nil {
			q.reply(nil, status.Error(codes.FailedPrecondition, err.Error()))
		} else {
			q.reply(&pb.TransferLeaderResponse{}, nil)
		}
	case *pb.RangeRequest, *pb.LeaseKeepAliveRequest:
		n.readSeq++
		token := binary.BigEndian.AppendUint64(nil, n.readSeq)
		if err := n.core.ReadIndex(token); err != nil {
			n.reject(q)
		} else {
			n.pendingReads[n.readSeq] = q
		}
	case *pb.Command:
		r.TimestampMs = uint64(time.Now().UnixMilli())
		if err := d.db.Validate(r); err != nil {
			q.reply(nil, status.Error(codes.InvalidArgument, err.Error()))
			return nil
		}
		data, err := proto.Marshal(r)
		if err != nil {
			return err
		}
		if err = n.core.Propose(data); err != nil {
			n.reject(q)
			return nil
		}
		n.proposals[n.core.Status().LastIndex] = proposal{st.Term, q}
	default:
		return errors.New("unknown RPC dispatch")
	}
	return nil
}
func (n *node) finishRead(q *call) error {
	if q.ctx.Err() != nil {
		return nil
	}
	switch req := q.req.(type) {
	case *pb.RangeRequest:
		if err := n.disk.db.ValidateRange(req); err != nil {
			q.reply(nil, status.Error(codes.InvalidArgument, err.Error()))
			return nil
		}
		r, err := n.disk.db.Range(req)
		if err != nil {
			return err
		}
		q.reply(r, nil)
	case *pb.LeaseKeepAliveRequest:
		if n.leaseTerm != n.core.Status().Term {
			n.reject(q)
			return nil
		}
		ttl, e := n.leases.KeepAlive(req.Id, n.millis())
		if e != nil {
			q.reply(nil, status.Error(codes.NotFound, e.Error()))
		} else {
			q.reply(&pb.LeaseKeepAliveResponse{Id: req.Id, TtlMs: ttl}, nil)
		}
	}
	return nil
}
func (n *node) completeWrite(q *call, r *pb.Result) {
	switch r.GetError() {
	case "":
		q.reply(r, nil)
	case "SESSION_EXPIRED", "SEQUENCE_ACKED":
		q.reply(nil, status.Error(codes.Aborted, r.Error))
	case "LEASE_NOT_FOUND":
		q.reply(nil, status.Error(codes.NotFound, r.Error))
	default:
		q.reply(nil, status.Error(codes.InvalidArgument, r.Error))
	}
}

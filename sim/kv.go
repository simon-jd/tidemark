package sim

import (
	"errors"
	"time"

	"github.com/simon-jd/tidemark/engine"
	"github.com/simon-jd/tidemark/internal/history"
	"github.com/simon-jd/tidemark/kv"
	pb "github.com/simon-jd/tidemark/proto/tidemark/v1"
	"github.com/simon-jd/tidemark/raft"
	"github.com/simon-jd/tidemark/vfs"
	"google.golang.org/protobuf/proto"
)

// The machine has no goroutines. Its scheduler is owned by the peer and is
// discarded along with the volatile memtables on a power cut.
type replica struct {
	m     *kv.Machine
	queue *engine.ManualScheduler
}

func (r *replica) applied() uint64             { return r.m.Applied() }
func (r *replica) durable() uint64             { n, e := r.m.DurableApplied(); must(e); return n }
func (r *replica) checkpoint(dir string) error { return r.m.Checkpoint(dir) }
func (r *replica) apply(e raft.Entry) ([]byte, error) {
	data := e.Data
	if e.Kind != raft.EntryNormal {
		data = nil
	}
	result, err := r.m.Apply(e.Index, data)
	if err != nil || result == nil {
		return nil, err
	}
	return deterministic.Marshal(result)
}
func (r *replica) read(data []byte) ([]byte, error) {
	req := new(pb.RangeRequest)
	if err := proto.Unmarshal(data, req); err != nil {
		return nil, err
	}
	v, err := r.m.Range(req)
	if err != nil {
		return nil, err
	}
	return deterministic.Marshal(v)
}
func (r *replica) background() error { r.queue.Step(); return r.m.Err() }

type session struct {
	id, seq uint64
	seen    history.Snapshot
}

func (c *session) allocate() *pb.Session {
	c.seq++
	return &pb.Session{ClientId: c.id, Seq: c.seq, AckedSeq: c.seq - 1}
}

type kvWork struct {
	sessions                  [6]session
	initialized               bool
	records                   []history.Record
	bankActive, bankCompleted int
}
type bootstrap struct{}
type registration struct{}

var deterministic = proto.MarshalOptions{Deterministic: true}

func (w *kvWork) clients() int { return len(w.sessions) }
func (w *kvWork) open(f vfs.FS, dir string) machine {
	q := new(engine.ManualScheduler)
	db, e := kv.Open(f, dir, kv.Options{Engine: engine.Options{Scheduler: q, MemtableBytes: 24 << 10, LevelBaseBytes: 48 << 10, TargetFileBytes: 24 << 10, L0Trigger: 3, CacheBytes: 128 << 10}})
	must(e)
	return &replica{db, q}
}
func (w *kvWork) ready(i int) bool {
	return w.initialized || i == 0 || w.sessions[i].id == 0
}
func (w *kvWork) begin(s *system, q *request) {
	c := &w.sessions[q.client]
	cmd := &pb.Command{TimestampMs: uint64(s.now)}
	switch {
	case c.id == 0:
		q.model = registration{}
		cmd.Operation = &pb.Command_RegisterSession{RegisterSession: &pb.RegisterSessionRequest{}}
	case !w.initialized:
		q.model = bootstrap{}
		task := history.Bootstrap()
		task.Session = c.allocate()
		cmd.Operation = &pb.Command_Txn{Txn: task}
	default:
		// Two clients exercise full-state transfers. Periodically let their
		// requests drain to create a real quiescent boundary for the checker.
		ledger := q.client >= 4 && w.bankCompleted < history.Segment
		if ledger {
			w.bankActive++
		}
		op := history.Generate(s.rng, c.seen, ledger)
		q.model = op
		q.read = op.ReadOnly()
		if q.read {
			b, e := deterministic.Marshal(op.Read())
			must(e)
			q.data = b
			return
		}
		task := op.Txn()
		task.Session = c.allocate()
		cmd.Operation = &pb.Command_Txn{Txn: task}
	}
	b, e := deterministic.Marshal(cmd)
	must(e)
	q.data = b
}

func (w *kvWork) complete(s *system, q *request, reply []byte) {
	c := &w.sessions[q.client]
	r := new(pb.Result)
	if !q.read {
		must(proto.Unmarshal(reply, r))
		if r.Error != "" {
			violation("Session", "client %d seq %d: %s", q.client, c.seq, r.Error)
		}
	}
	switch op := q.model.(type) {
	case registration:
		c.id = r.GetRegisterSession().GetClientId()
		if c.id == 0 {
			violation("Session", "missing session id")
		}
		c.seen = history.Initial()
	case bootstrap:
		if !r.GetTxn().GetSucceeded() {
			violation("AcknowledgedWrite", "initialization ran twice")
		}
		w.initialized = true
	case history.Op:
		var a history.Answer
		var e error
		if q.read {
			v := new(pb.RangeResponse)
			must(proto.Unmarshal(reply, v))
			a, e = op.ReadResult(v)
		} else {
			a, e = op.WriteResult(r.GetTxn())
		}
		if e != nil {
			violation("StateMachineSafety", "invalid response: %v", e)
		}
		c.seen.Observe(op, a)
		if op.Ledger() {
			w.bankActive--
			w.bankCompleted++
			if w.bankCompleted >= history.Segment && w.bankActive == 0 {
				w.bankCompleted = 0
			}
		}
		w.records = append(w.records, history.Record{Client: q.client, Call: int64(q.start), Return: int64(s.report.Events), In: op, Out: a})
		if s.Trace != nil {
			s.trace("  reply id=%d client=%d seq=%d op=%d key=%d written=%t", q.id, c.id, c.seq, op.Kind, op.Key, a.Written)
		}
	}
}
func (w *kvWork) finish(s *system) {
	var expected string
	var last history.Snapshot
	for _, peer := range s.nodes[1:] {
		m := peer.machine.(*replica).m
		hash, e := m.Hash()
		must(e)
		if peer.id == 1 {
			expected = hash
			if w.initialized {
				all, e := m.Range(history.All())
				must(e)
				last, e = history.Decode(all)
				if e != nil {
					violation("StateMachineSafety", "final scan: %v", e)
				}
			}
		} else if hash != expected {
			violation("StateMachineSafety", "n=%d differs from n=1 after healing", peer.id)
		}
	}
	if !w.initialized {
		if s.Events >= 50000 {
			violation("liveness", "initialization did not finish")
		}
		return
	}
	result, e := history.Check(history.Initial(), w.records, last, 60*time.Second)
	s.report.AckedWrites = result.Writes
	s.report.Registers = result.RegisterOps
	s.report.Transfers = result.AccountOps
	s.report.Histories = result.Histories
	s.report.Timeouts = result.Timeouts
	if e != nil {
		switch {
		case errors.Is(e, history.ErrUnknown):
			violation("PorcupineTimeout", "%v", e)
		case errors.Is(e, history.ErrAck):
			violation("AcknowledgedWrite", "%v", e)
		case errors.Is(e, history.ErrTotal):
			violation("Conservation", "%v", e)
		default:
			violation("Linearizability", "%v", e)
		}
	}
}

package sim

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io/fs"
	"path/filepath"

	"github.com/simon-jd/tidemark/raft"
	"github.com/simon-jd/tidemark/vfs"
)

type machine interface {
	applied() uint64
	durable() uint64
	checkpoint(dir string) error
	apply(raft.Entry) ([]byte, error)
	read([]byte) ([]byte, error)
	background() error
}
type program interface {
	clients() int
	open(vfs.FS, string) machine
	begin(*system, *request)
	complete(*system, *request, []byte)
	finish(*system)
}
type request struct {
	client, start int
	id            uint64
	read          bool
	data          []byte
	model         any
}

func (s *system) invoke(e event) {
	q := s.flights[e.client]
	if q != e.req {
		return
	} // timer left over from an already consumed reply
	if q == nil {
		if s.healing {
			return
		}
		if w, ok := s.workload.(*kvWork); ok && !w.ready(e.client) {
			s.add(e, 12)
			return
		}
		q = &request{id: uint64(s.report.Events), client: e.client, start: s.report.Events}
		s.workload.begin(s, q)
		s.flights[e.client] = q
	}
	// A stale hint or isolated leader can receive another client's request.
	// Neither transport loss nor an election changes the operation identity.
	var p *peer
	if s.healing || s.rng.IntN(4) != 0 {
		p = s.leader()
	}
	if p == nil {
		p = s.nodes[1+s.rng.IntN(s.Nodes)]
	}
	e.req = q
	if p.node == nil || p.busy != nil || p.node.Status().Role != raft.Leader {
		s.add(e, 3+s.rng.IntN(12))
		return
	}
	if s.Trace != nil {
		s.trace("  request=%d leader=%d read=%t bytes=%d", q.id, p.id, q.read, len(q.data))
	}
	if q.read {
		if _, ok := p.reads[q.id]; !ok {
			var id [8]byte
			binary.BigEndian.PutUint64(id[:], q.id)
			if p.node.ReadIndex(id[:]) == nil {
				p.reads[q.id] = readTicket{q, p.latestRound + 1}
			}
		}
	} else {
		if err := p.node.Propose(q.data); err == nil {
			st := p.node.Status()
			p.pending[st.LastIndex] = proposal{st.Term, q}
		}
	}
	s.drive(p)
	s.add(e, 45+s.rng.IntN(60))
}
func (s *system) reply(q *request, answer []byte) {
	if s.flights[q.client] != q || s.chance("reply_loss", 24) {
		return
	}
	s.add(event{kind: response, client: q.client, req: q, answer: answer}, 1+s.rng.IntN(5))
}
func (s *system) response(e event) {
	q := e.req
	if s.flights[q.client] != q {
		return
	}
	s.workload.complete(s, q, e.answer)
	s.report.Acknowledged++
	if !q.read {
		s.report.AckedWrites++
	}
	s.flights[q.client] = nil
	if !s.healing {
		s.add(event{kind: invoke, client: q.client}, 12+s.rng.IntN(45))
	}
}

// The protocol-only workload keeps a prefix digest as its state machine.
// It provides a cheap independent oracle for replay and snapshot restores.
type raftWork struct{}

func workloadFor(c Config) program {
	if c.RaftOnly {
		return raftWork{}
	}
	return new(kvWork)
}
func (raftWork) clients() int { return 3 }
func (raftWork) open(f vfs.FS, dir string) machine {
	must(f.MkdirAll(dir))
	m := &logMachine{f: f, dir: dir}
	b, e := vfs.ReadFile(f, filepath.Join(dir, "prefix"))
	if e == nil {
		m.idx = binary.BigEndian.Uint64(b)
		m.synced = m.idx
		copy(m.hash[:], b[8:])
	} else if !errors.Is(e, fs.ErrNotExist) {
		panic(e)
	}
	return m
}
func (raftWork) begin(s *system, q *request) {
	q.read = s.rng.IntN(4) == 0
	q.data = binary.BigEndian.AppendUint64(nil, q.id)
}
func (raftWork) complete(_ *system, q *request, data []byte) {
	if !bytes.Equal(data, q.data) {
		violation("AcknowledgedWrite", "request %d completed from a different log entry", q.id)
	}
}
func (raftWork) finish(s *system) {
	for _, p := range s.nodes[1:] {
		m := p.machine.(*logMachine)
		if m.hash != s.checks.committed[m.idx] {
			violation("AcknowledgedWrite", "prefix mismatch on node %d after healing", p.id)
		}
	}
}

type logMachine struct {
	f           vfs.FS
	dir         string
	idx, synced uint64
	hash        digest
}

func (m *logMachine) applied() uint64 { return m.idx }
func (m *logMachine) durable() uint64 { return m.synced }
func (m *logMachine) checkpoint(dir string) error {
	must(m.f.MkdirAll(dir))
	b := append(binary.BigEndian.AppendUint64(nil, m.idx), m.hash[:]...)
	must(vfs.AtomicWrite(m.f, filepath.Join(m.dir, "prefix"), b))
	m.synced = m.idx
	return vfs.AtomicWrite(m.f, filepath.Join(dir, "prefix"), b)
}
func (m *logMachine) apply(e raft.Entry) ([]byte, error) {
	m.idx = e.Index
	m.hash = hashEntry(m.hash, e)
	return e.Data, nil
}
func (m *logMachine) read(data []byte) ([]byte, error) { return data, nil }
func (m *logMachine) background() error                { return nil }

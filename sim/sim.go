// Package sim drives the same Raft, WAL and application used by the server.
// A single virtual-time queue owns every participant, including client
// retries. Only the final history checker is allowed to use real time.
package sim

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"runtime/debug"
	"slices"

	"github.com/simon-jd/tidemark/raft"
	"github.com/simon-jd/tidemark/raftlog"
	"github.com/simon-jd/tidemark/vfs"
)

type Config struct {
	Seed    uint64
	Events  int
	Nodes   int // zero alternates between three and five
	Disable map[string]bool
	Trace   io.Writer
	// RaftOnly skips the KV workload for pure protocol development.
	RaftOnly bool
}

var Faults = []string{"loss", "delay", "duplicate", "split", "one_way", "isolate", "bridge", "crash", "torn", "fsync", "reply_loss", "transfer", "membership"}

type Report struct {
	Seed          uint64         `json:"seed"`
	Nodes         int            `json:"nodes"`
	Events        int            `json:"events"`
	Faults        map[string]int `json:"faults"`
	Promotions    int            `json:"promotions"`
	Additions     int            `json:"additions"`
	Removals      int            `json:"removals"`
	ConfigApplies int            `json:"config_applies"`
	Elections     int            `json:"elections"`
	Checkpoints   int            `json:"checkpoints"`
	Restores      int            `json:"restores"`
	Replays       int            `json:"replays"`
	AckedWrites   int            `json:"acked_writes"`
	Acknowledged  int            `json:"acknowledged"`
	Registers     int            `json:"register_ops"`
	Transfers     int            `json:"account_ops"`
	Histories     int            `json:"histories"`
	Timeouts      int            `json:"timeouts"`
	Violation     string         `json:"violation,omitempty"`
	Failure       string         `json:"failure,omitempty"`
}

type system struct {
	Config
	report      Report
	rng         *rand.Rand
	now, serial int
	ids         []uint64
	nodes       []*peer // index zero is never an endpoint
	queue       eventHeap
	blocked     [6][6]bool
	healing     bool
	checks      invariants
	workload    program
	flights     []*request
}
type peer struct {
	id                      uint64
	epoch                   int
	disk                    *vfs.Mem
	fs                      *vfs.Fault
	node                    *raft.Node
	log                     *raftlog.Log
	machine                 machine
	stable                  raft.HardState
	snapshot                raft.Snapshot
	stableLast              uint64
	failAt                  int
	busy                    *raft.Ready
	waiting                 []event
	incoming                *image
	lastImage               *image
	pending                 map[uint64]proposal
	reads                   map[uint64]readTicket
	latestRound             uint64
	readAcks                [6]uint64
	prefix                  []digest
	last                    raft.Status
	highCommit, highApplied uint64
}
type readTicket struct {
	req      *request
	minRound uint64
}
type proposal struct {
	term uint64
	req  *request
}
type failure struct{ kind, detail string }

func (f failure) Error() string                  { return f.kind + ": " + f.detail }
func violation(name, format string, args ...any) { panic(failure{name, fmt.Sprintf(format, args...)}) }
func must(e error) {
	if e != nil {
		panic(e)
	}
}
func (s *system) trace(format string, args ...any) {
	if s.Trace != nil {
		fmt.Fprintf(s.Trace, format+"\n", args...)
	}
}
func (s *system) enabled(name string) bool { return !s.healing && !s.Disable[name] }
func (s *system) chance(name string, n int) bool {
	if !s.enabled(name) || s.rng.IntN(n) != 0 {
		return false
	}
	s.report.Faults[name]++
	return true
}

func Run(c Config) (result Report, err error) {
	if c.Nodes == 0 {
		c.Nodes = 3 + 2*int(c.Seed%2)
	}
	if (c.Nodes != 3 && c.Nodes != 5) || c.Events < 500 {
		return result, fmt.Errorf("invalid simulation size")
	}
	for name := range c.Disable {
		known := false
		for _, f := range Faults {
			if f == name {
				known = true
				break
			}
		}
		if !known {
			return result, fmt.Errorf("unknown fault %q", name)
		}
	}
	s := &system{Config: c, report: Report{Seed: c.Seed, Nodes: c.Nodes, Faults: map[string]int{}}, rng: rand.New(rand.NewPCG(c.Seed, 0xcafef00da115afe)), nodes: make([]*peer, c.Nodes+1)}
	defer func() {
		if problem := recover(); problem != nil {
			kind, detail := "internal", fmt.Sprint(problem)
			if f, ok := problem.(failure); ok {
				kind = f.kind
				detail = f.detail
			} else {
				detail += string(debug.Stack())
			}
			s.report.Violation = kind
			s.report.Failure = detail
			err = fmt.Errorf("seed=%d event=%d t=%d %s: %s", s.Seed, s.report.Events, s.now, kind, detail)
		}
		result = s.report
	}()
	s.checks.init()
	for _, f := range Faults {
		s.report.Faults[f] = 0
	}
	s.workload = workloadFor(c)
	for i := 1; i <= c.Nodes; i++ {
		s.ids = append(s.ids, uint64(i))
	}
	for _, id := range s.ids {
		p := &peer{id: id, disk: vfs.NewMem()}
		s.nodes[id] = p
		s.boot(p)
		s.add(event{kind: tick, node: id}, 1+s.rng.IntN(10))
		s.add(event{kind: background, node: id}, 8+s.rng.IntN(15))
	}
	s.flights = make([]*request, s.workload.clients())
	for i := range s.flights {
		s.add(event{kind: invoke, client: i}, 140+s.rng.IntN(30))
	}
	if s.enabled("membership") {
		s.add(event{kind: promote}, 550)
	}
	s.add(event{kind: partition}, 300)
	s.add(event{kind: stop}, 350+s.rng.IntN(350))
	s.add(event{kind: transfer}, 700+s.rng.IntN(1000))
	// Reserve a quiet suffix for outstanding clients to receive their real
	// answers and for lagging replicas to process the final committed prefix.
	healAt := c.Events - min(c.Events/4, max(2000, c.Events/20))
	for s.report.Events < c.Events {
		if s.report.Events == healAt {
			s.healing = true
			s.blocked = [6][6]bool{}
			for _, p := range s.nodes[1:] {
				if p.node == nil {
					s.boot(p)
				}
			}
		}
		s.step()
	}
	// Draining a short schedule may need a few extra events. Track them,
	// never discard an incomplete write or manufacture a successful answer.
	for !s.converged() && s.report.Events < c.Events+20000 {
		s.step()
	}
	if !s.converged() {
		violation("liveness", "did not settle after healing")
	}
	if s.report.Acknowledged == 0 && c.Events >= 5000 {
		violation("liveness", "no operations completed")
	}
	s.workload.finish(s)
	return s.report, nil
}

func (s *system) converged() bool {
	for _, q := range s.flights {
		if q != nil {
			return false
		}
	}
	last := uint64(len(s.checks.committed) - 1)
	for _, p := range s.nodes[1:] {
		if p.node == nil || p.machine.applied() != last || p.node.Status().LastIndex != last {
			return false
		}
		if voters, _ := p.node.Members(); len(voters) != s.Nodes {
			return false
		}
		if p.prefix[last] != s.checks.committed[last] {
			violation("AcknowledgedWrite", "node %d lost committed prefix at %d", p.id, last)
		}
	}
	return last > 0
}
func (s *system) step() {
	e := s.queue.remove()
	s.now = e.at
	s.report.Events++
	p := s.nodes[e.node]
	if s.Trace != nil {
		s.trace("%d t=%d q=%d %s n=%d c=%d m=%s %d>%d term=%d idx=%d prev=%d commit=%d read=%d reject=%t entries=%d", s.report.Events, s.now, e.seq, e.kind, pID(p), e.client, e.msg.Type, e.msg.From, e.msg.To, e.msg.Term, e.msg.Index, e.msg.LogTerm, e.msg.Commit, e.msg.ReadID, e.msg.Reject, len(e.msg.Entries))
	}
	switch e.kind {
	case tick:
		s.add(e, 10)
		if p.node != nil && p.busy == nil {
			p.node.Tick()
			s.drive(p)
		}
	case deliver:
		if p.node == nil || s.blocked[e.msg.From][e.msg.To] {
			return
		}
		if p.busy != nil {
			p.waiting = append(p.waiting, e)
			return
		}
		s.receive(p, e)
	case syncDone:
		if p.node == nil || e.epoch != p.epoch {
			return
		}
		s.synced(p)
	case stop:
		if s.healing {
			return
		}
		if s.enabled("crash") {
			target := s.nodes[1+s.rng.IntN(s.Nodes)]
			if s.rng.IntN(3) == 0 {
				if l := s.leader(); l != nil {
					target = l
				}
			}
			if target.node != nil {
				s.report.Faults["crash"]++
				s.crash(target)
			}
		}
		s.add(e, 120+s.rng.IntN(650))
	case restart:
		if p.node == nil && e.epoch == p.epoch {
			s.boot(p)
		}
	case partition:
		if !s.healing {
			s.partition()
			s.add(e, 260+s.rng.IntN(620))
		}
	case transfer:
		if s.healing {
			return
		}
		if l := s.leader(); l != nil && s.enabled("transfer") && l.busy == nil {
			to := (l.id+uint64(s.rng.IntN(s.Nodes-1)))%uint64(s.Nodes) + 1
			if err := l.node.TransferLeader(to); err == nil {
				s.report.Faults["transfer"]++
				s.drive(l)
			}
		}
		s.add(e, 800+s.rng.IntN(1300))
	case promote:
		if l := s.leader(); l != nil && l.busy == nil {
			voters, learners := l.node.Members()
			var change raft.ConfigChange
			switch {
			case len(learners) > 0:
				change = raft.ConfigChange{Type: raft.PromoteLearner, ID: learners[0]}
			case len(voters) < s.Nodes:
				for _, id := range s.ids {
					if !slices.Contains(voters, id) {
						change = raft.ConfigChange{Type: raft.AddLearner, ID: id}
						break
					}
				}
			case !s.healing && s.rng.IntN(4) == 0:
				target := voters[s.rng.IntN(len(voters))]
				if s.rng.IntN(2) == 0 {
					target = l.id
				}
				change = raft.ConfigChange{Type: raft.RemoveMember, ID: target}
			}
			if change.ID != 0 {
				err := l.node.ProposeConfigChange(change)
				if err == nil {
					s.report.Faults["membership"]++
					switch change.Type {
					case raft.AddLearner:
						s.report.Additions++
					case raft.PromoteLearner:
						s.report.Promotions++
					case raft.RemoveMember:
						s.report.Removals++
					}
					s.trace("  config leader=%d type=%d target=%d voters=%v learners=%v", l.id, change.Type, change.ID, voters, learners)
					s.drive(l)
				}
			}
		}
		s.add(e, 80+s.rng.IntN(128))
	case background:
		s.add(e, 16+s.rng.IntN(32))
		if p.node != nil && p.busy == nil {
			if err := p.machine.background(); err != nil {
				s.ioError(p, err)
				return
			}
			if p.machine.applied() >= p.snapshot.Index+96 && s.rng.IntN(3) == 0 {
				s.compact(p)
			}
		}
	case invoke:
		s.invoke(e)
	case response:
		s.response(e)
	default:
		panic("unknown event")
	}
}

// Any transition affecting a peer is checked before parking it on the
// fsync queue. All other peers and their previously checked prefixes are
// immutable during that event.
func (s *system) drive(p *peer) {
	for p.node != nil && p.busy == nil {
		r, ok := p.node.Ready()
		if !ok {
			s.observe(p)
			return
		}
		s.record(p, r)
		s.observe(p)
		for _, m := range r.Immediate {
			s.emit(p, m)
		}
		if r.HardState != (raft.HardState{}) && r.HardState != p.stable || len(r.Entries) > 0 || r.Snapshot != nil {
			p.busy = &r
			delta := 1 + s.rng.IntN(3)
			if s.rng.IntN(80) == 0 {
				delta += s.rng.IntN(20)
			}
			s.add(event{kind: syncDone, node: p.id, epoch: p.epoch}, delta)
			return
		}
		s.advance(p, r)
	}
}
func (s *system) advance(p *peer, r raft.Ready) {
	for _, m := range r.Messages {
		s.emit(p, m)
	}
	for _, entry := range r.CommittedEntries {
		s.checkApplication(p, entry)
		answer, err := p.machine.apply(entry)
		if err != nil {
			s.ioError(p, err)
			return
		}
		if task, ok := p.pending[entry.Index]; ok {
			delete(p.pending, entry.Index)
			if task.term == entry.Term {
				s.reply(task.req, answer)
			}
		}
	}
	for _, rs := range r.ReadStates {
		id := binary.BigEndian.Uint64(rs.Context)
		ticket := p.reads[id]
		q := ticket.req
		delete(p.reads, id)
		if q == nil || rs.Err != nil {
			continue
		}
		voters, _ := p.node.Members()
		witnesses := 1
		for _, peer := range voters {
			if peer != p.id && p.readAcks[peer] >= ticket.minRound {
				witnesses++
			}
		}
		if witnesses <= len(voters)/2 {
			violation("ReadBarrier", "n=%d request=%d has %d/%d fresh heartbeat witnesses", p.id, id, witnesses, len(voters))
		}
		if p.machine.applied() < rs.Index {
			violation("ReadBarrier", "applied %d < read %d", p.machine.applied(), rs.Index)
		}
		answer, err := p.machine.read(q.data)
		if err != nil {
			s.ioError(p, err)
			return
		}
		s.reply(q, answer)
	}
	p.node.Advance(r)
	for _, e := range r.CommittedEntries {
		if e.Kind == raft.EntryConfig {
			s.report.ConfigApplies++
		}
	}
}
func (s *system) ioError(p *peer, e error) {
	if !errors.Is(e, errSync) {
		panic(e)
	}
	s.report.Faults["fsync"]++
	s.crash(p)
}
func pID(p *peer) uint64 {
	if p == nil {
		return 0
	}
	return p.id
}

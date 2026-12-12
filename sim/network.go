package sim

import (
	"github.com/simon-jd/tidemark/raft"
)

type kind uint8

const (
	tick kind = iota
	deliver
	syncDone
	stop
	restart
	partition
	transfer
	background
	invoke
	response
	promote
)

func (k kind) String() string {
	return [...]string{"tick", "deliver", "fsync", "crash", "restart", "partition", "transfer", "scheduler", "request", "reply", "membership"}[k]
}

type event struct {
	at, seq       int
	kind          kind
	node          uint64
	epoch, client int
	msg           raft.Message
	snap          *image
	req           *request
	answer        []byte
}

func (e event) before(other event) bool {
	return e.at < other.at || e.at == other.at && e.seq < other.seq
}

// A typed heap avoids boxing two billion events. Sequence numbers break
// equal-time ties without involving map order or wall-clock scheduling.
type eventHeap []event

func (s *system) add(e event, delay int) {
	s.serial++
	e.at = s.now + delay
	e.seq = s.serial
	i := len(s.queue)
	s.queue = append(s.queue, event{})
	for i > 0 {
		j := (i - 1) / 2
		if !e.before(s.queue[j]) {
			break
		}
		s.queue[i] = s.queue[j]
		i = j
	}
	s.queue[i] = e
}
func (h *eventHeap) remove() event {
	a := *h
	top := a[0]
	n := len(a) - 1
	x := a[n]
	a[n] = event{}
	a = a[:n]
	i := 0
	for i*2+1 < n {
		j := i*2 + 1
		if j+1 < n && a[j+1].before(a[j]) {
			j++
		}
		if !a[j].before(x) {
			break
		}
		a[i] = a[j]
		i = j
	}
	if n != 0 {
		a[i] = x
	}
	*h = a
	return top
}
func (s *system) leader() *peer {
	var best *peer
	for _, p := range s.nodes[1:] {
		if p.node != nil && p.node.Status().Role == raft.Leader && (best == nil || best.node.Status().Term < p.node.Status().Term) {
			best = p
		}
	}
	return best
}
func (s *system) partition() {
	s.blocked = [6][6]bool{}
	choice := s.rng.IntN(6)
	if choice > 3 {
		return
	}
	family := []string{"split", "one_way", "isolate", "bridge"}[choice]
	if !s.enabled(family) {
		return
	}
	perm := s.rng.Perm(s.Nodes)
	var left [6]bool
	for _, i := range perm[:1+s.rng.IntN(s.Nodes-1)] {
		left[i+1] = true
	}
	via := uint64(perm[0] + 1)
	if family == "isolate" {
		if l := s.leader(); l != nil {
			via = l.id
		}
		left = [6]bool{}
		left[via] = true
	}
	if family == "bridge" {
		left = [6]bool{}
		for _, i := range perm[1 : 1+s.Nodes/2] {
			left[i+1] = true
		}
	}
	for _, a := range s.ids {
		for _, b := range s.ids {
			if family == "one_way" && !left[a] || family == "bridge" && (a == via || b == via) {
				continue
			}
			s.blocked[a][b] = left[a] != left[b]
		}
	}
	s.report.Faults[family]++
	if s.Trace != nil {
		s.trace("  net=%s via=%d left=%v", family, via, left)
	}
}
func (s *system) emit(p *peer, m raft.Message) {
	s.checkReply(p, m)
	if m.Type == raft.MsgHeartbeat {
		p.latestRound = max(p.latestRound, m.ReadID)
	}
	if s.blocked[m.From][m.To] || s.chance("loss", 32) {
		return
	}
	e := event{kind: deliver, node: m.To, msg: m}
	if m.Type == raft.MsgSnap {
		if p.lastImage == nil || p.lastImage.meta.Index != m.Snapshot.Index {
			panic("snapshot missing at source")
		}
		e.snap = p.lastImage
	}
	d := 1
	if s.chance("delay", 5) {
		d += 1 + s.rng.IntN(34)
	}
	s.add(e, d)
	if s.chance("duplicate", 80) {
		s.add(e, d+1+s.rng.IntN(30))
	}
}
func (s *system) receive(p *peer, e event) {
	p.incoming = e.snap
	if e.msg.Type == raft.MsgHeartbeatResp && !e.msg.Reject && e.msg.Term == p.node.Status().Term {
		p.readAcks[e.msg.From] = max(p.readAcks[e.msg.From], e.msg.ReadID)
	}
	if err := p.node.Step(e.msg); err != nil {
		violation("Protocol", "node %d %v: %v", p.id, e.msg.Type, err)
	}
	s.drive(p)
}

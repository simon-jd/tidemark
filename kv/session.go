package kv

import (
	"errors"
	"math"

	"github.com/simon-jd/tidemark/engine"
	pb "github.com/simon-jd/tidemark/proto/tidemark/v1"
	"google.golang.org/protobuf/proto"
)

// Acknowledgements are cumulative. Seen is only a fast path: concurrent
// clients can submit 3 before 2, so a missing reply above acked is a hole.
type session struct{ last, acked, seen uint64 }

func (s session) pack() []byte {
	return order.AppendUint64(order.AppendUint64(ordinal(s.last), s.acked), s.seen)
}
func parseSession(b []byte) (session, error) {
	if len(b) != 24 {
		return session{}, errors.New("corrupt client session")
	}
	return session{order.Uint64(b), order.Uint64(b[8:]), order.Uint64(b[16:])}, nil
}
func reply(id, seq uint64) []byte { return order.AppendUint64(key(replyKey, id), seq) }
func header(c *pb.Command) *pb.Session {
	switch {
	case c.GetTxn() != nil:
		return c.GetTxn().Session
	case c.GetGrant() != nil:
		return c.GetGrant().Session
	case c.GetRevoke() != nil:
		return c.GetRevoke().Session
	}
	return nil
}
func (m *Machine) discardReplies(b *engine.Batch, id, lo, hi uint64) error {
	if hi <= lo {
		return nil
	}
	if hi-lo <= 32 {
		for i := lo; i < hi; i++ {
			b.Delete(reply(id, i+1))
		}
		return nil
	}
	return m.db.Scan(reply(id, lo+1), append(reply(id, hi), 0), func(k, _ []byte) bool { b.Delete(k); return true })
}
func (m *Machine) expireSessions(b *engine.Batch, except, now uint64) error {
	if now < m.opts.SessionTTLMillis {
		return nil
	}
	var dead []uint64
	var bad error
	err := m.db.Scan([]byte{sessionKey}, []byte{sessionKey + 1}, func(k, v []byte) bool {
		if len(k) != 9 {
			bad = errors.New("corrupt session key")
			return false
		}
		id := order.Uint64(k[1:])
		if id == except {
			return true
		}
		s, e := parseSession(v)
		if e != nil {
			bad = e
			return false
		}
		if now >= s.last && now-s.last >= m.opts.SessionTTLMillis {
			dead = append(dead, id)
		}
		return true
	})
	if err != nil {
		return err
	}
	if bad != nil {
		return bad
	}
	for _, id := range dead {
		b.Delete(key(sessionKey, id))
		if e := m.discardReplies(b, id, 0, math.MaxUint64); e != nil {
			return e
		}
	}
	return nil
}

func (m *Machine) execute(b *engine.Batch, index, now uint64, c *pb.Command) (*pb.Result, uint64, error) {
	h := header(c)
	if index%4096 == 0 {
		if err := m.expireSessions(b, h.GetClientId(), now); err != nil {
			return nil, 0, err
		}
	}
	if c.GetRegisterSession() != nil {
		b.Set(key(sessionKey, index), session{last: now}.pack())
		return &pb.Result{Response: &pb.Result_RegisterSession{RegisterSession: &pb.RegisterSessionResponse{ClientId: index, TtlMs: m.opts.SessionTTLMillis}}}, m.revision, nil
	}
	if id := c.GetExpireLease(); id != 0 {
		return m.revoke(b, id, true)
	}
	id, seq := h.ClientId, h.Seq
	k := key(sessionKey, id)
	record, exists, e := m.db.Get(k)
	if e != nil {
		return nil, 0, e
	}
	if !exists {
		return &pb.Result{Error: "SESSION_EXPIRED"}, m.revision, nil
	}
	s, e := parseSession(record)
	if e != nil {
		return nil, 0, e
	}
	if now >= s.last && now-s.last >= m.opts.SessionTTLMillis {
		b.Delete(k)
		if e = m.discardReplies(b, id, s.acked, s.seen); e != nil {
			return nil, 0, e
		}
		return &pb.Result{Error: "SESSION_EXPIRED"}, m.revision, nil
	}
	if seq <= s.acked {
		return &pb.Result{Error: "SEQUENCE_ACKED"}, m.revision, nil
	}
	if h.AckedSeq > s.acked {
		if e = m.discardReplies(b, id, s.acked, min(h.AckedSeq, s.seen)); e != nil {
			return nil, 0, e
		}
		s.acked = h.AckedSeq
	}
	s.last = now
	rk := reply(id, seq)
	if seq <= s.seen {
		raw, ok, e := m.db.Get(rk)
		if e != nil {
			return nil, 0, e
		}
		if ok {
			result := new(pb.Result)
			if e := proto.Unmarshal(raw, result); e != nil {
				return nil, 0, e
			}
			b.Set(k, s.pack())
			return result, m.revision, nil
		}
	}
	s.seen = max(s.seen, seq)
	var result *pb.Result
	rev := m.revision
	switch {
	case c.GetGrant() != nil:
		ttl := c.GetGrant().TtlMs
		b.Set(key(leaseKey, index), ordinal(ttl))
		result = &pb.Result{Response: &pb.Result_Grant{Grant: &pb.LeaseGrantResponse{Id: index, TtlMs: ttl}}}
	case c.GetRevoke() != nil:
		result, rev, e = m.revoke(b, c.GetRevoke().Id, false)
	default:
		result, rev, e = m.transaction(b, c.GetTxn())
	}
	if e != nil {
		return nil, 0, e
	}
	encoded, e := encoding.Marshal(result)
	if e != nil {
		return nil, 0, e
	}
	b.Set(k, s.pack())
	b.Set(rk, encoded)
	return result, rev, nil
}

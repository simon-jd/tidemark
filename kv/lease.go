package kv

import (
	"errors"
	"math"
	"slices"

	"github.com/simon-jd/tidemark/engine"
	pb "github.com/simon-jd/tidemark/proto/tidemark/v1"
)

func (m *Machine) Leases() (map[uint64]uint64, error) {
	out := make(map[uint64]uint64)
	var bad error
	e := m.db.Scan([]byte{leaseKey}, []byte{leaseKey + 1}, func(k, v []byte) bool {
		if len(k) != 9 || len(v) != 8 {
			bad = errors.New("corrupt lease")
			return false
		}
		out[order.Uint64(k[1:])] = order.Uint64(v)
		return true
	})
	if e != nil {
		return nil, e
	}
	return out, bad
}
func (m *Machine) revoke(b *engine.Batch, id uint64, expiration bool) (*pb.Result, uint64, error) {
	_, exists, e := m.db.Get(key(leaseKey, id))
	if e != nil {
		return nil, 0, e
	}
	if !exists && !expiration {
		return &pb.Result{Error: ErrLeaseNotFound.Error()}, m.revision, nil
	}
	var count uint64
	if exists {
		lo, hi := key(attachmentKey, id), key(attachmentKey, id+1)
		if id == math.MaxUint64 {
			hi = []byte{attachmentKey + 1}
		}
		err := m.db.Scan(lo, hi, func(k, _ []byte) bool {
			b.Delete(k)
			b.Delete(dataKey(k[len(lo):]))
			m.note(k[len(lo):], nil)
			count++
			return true
		})
		if err != nil {
			return nil, 0, err
		}
		b.Delete(key(leaseKey, id))
	}
	rev := m.revision
	if count > 0 {
		rev++
	}
	return &pb.Result{Response: &pb.Result_Revoke{Revoke: &pb.LeaseRevokeResponse{Revision: rev, Deleted: count}}}, rev, nil
}

// LeaseClock belongs to a leader, never to the replicated state. Pass a
// monotonic millisecond count. Reset only after the new leader has applied
// the barrier for its own term, including any prior expiration records.
type LeaseClock struct{ active map[uint64]lease }
type lease struct {
	ttl, due uint64
	expiring bool
}

func deadline(now, ttl uint64) uint64 {
	if math.MaxUint64-now < ttl {
		return math.MaxUint64
	}
	return now + ttl
}
func (l *LeaseClock) Reset(now uint64, leases map[uint64]uint64) {
	l.active = make(map[uint64]lease, len(leases))
	for id, ttl := range leases {
		l.Grant(id, ttl, now)
	}
}
func (l *LeaseClock) Grant(id, ttl, now uint64) {
	if l.active == nil {
		l.active = make(map[uint64]lease)
	}
	l.active[id] = lease{ttl: ttl, due: deadline(now, ttl)}
}
func (l *LeaseClock) Remove(id uint64) { delete(l.active, id) }
func (l *LeaseClock) KeepAlive(id, now uint64) (uint64, error) {
	v, ok := l.active[id]
	if !ok || v.expiring || now >= v.due {
		return 0, ErrLeaseNotFound
	}
	v.due = deadline(now, v.ttl)
	l.active[id] = v
	return v.ttl, nil
}

// Due returns each expired ID once. Once expiration has been proposed it
// is unsafe to acknowledge a racing keepalive. Retry re-arms only a
// proposal that the core synchronously refused to enqueue.
func (l *LeaseClock) Due(now uint64) []uint64 {
	var ids []uint64
	for id, v := range l.active {
		if !v.expiring && v.due <= now {
			v.expiring = true
			l.active[id] = v
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	return ids
}
func (l *LeaseClock) Retry(id uint64) {
	if v, ok := l.active[id]; ok {
		v.expiring = false
		l.active[id] = v
	}
}

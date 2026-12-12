package kv

import (
	"errors"
	"testing"

	pb "github.com/simon-jd/tidemark/proto/tidemark/v1"
	"github.com/simon-jd/tidemark/vfs"
	"google.golang.org/protobuf/proto"
)

func grant(t *testing.T, m *Machine, id, seq, ttl uint64) uint64 {
	t.Helper()
	r := apply(t, m, &pb.Command{TimestampMs: seq + 1, Operation: &pb.Command_Grant{Grant: &pb.LeaseGrantRequest{TtlMs: ttl, Session: sess(id, seq)}}})
	if r.GetGrant() == nil || r.GetGrant().TtlMs != ttl {
		t.Fatal(r)
	}
	return r.GetGrant().Id
}
func expire(id, ts uint64) *pb.Command {
	return &pb.Command{TimestampMs: ts, Operation: &pb.Command_ExpireLease{ExpireLease: id}}
}
func TestLeasesExpireOnlyByReplicatedEntry(t *testing.T) {
	m := store(t, vfs.NewMem(), "db")
	defer m.Close()
	client := register(t, m, 1)
	id := grant(t, m, client, 1, 3000)
	a, b, c := opPut("a", "x"), opPut("b", "y"), opPut("c", "z")
	a.GetPut().Lease = id
	b.GetPut().Lease = id
	apply(t, m, txn(client, 2, a, b, c))
	apply(t, m, txn(client, 3, opPut("b", "detached")))
	all, err := m.Leases()
	ok(t, err)
	var l LeaseClock
	l.Reset(100, all)
	if _, err := l.KeepAlive(id, 2800); err != nil {
		t.Fatal(err)
	}
	if due := l.Due(5799); len(due) != 0 {
		t.Fatal("early expiry", due)
	}
	l.Reset(5700, all)
	if due := l.Due(8699); len(due) != 0 {
		t.Fatal("expiry after election", due)
	}
	due := l.Due(8700)
	if len(due) != 1 || due[0] != id {
		t.Fatal(due)
	}
	if _, err := l.KeepAlive(id, 8701); !errors.Is(err, ErrLeaseNotFound) {
		t.Fatal("acknowledged a racing expiration", err)
	}
	if point(t, m, "a") == nil {
		t.Fatal("local clock deleted data")
	}
	r := apply(t, m, expire(id, 8701))
	if r.GetRevoke().Deleted != 1 || point(t, m, "a") != nil || point(t, m, "b") == nil || point(t, m, "c") == nil {
		t.Fatal(r)
	}
	if len(l.Due(12000)) != 0 {
		t.Fatal("duplicate expiry proposal")
	}
	bad := opPut("b", "bad")
	bad.GetPut().Lease = id
	fail := apply(t, m, txn(client, 4, opPut("x", "early"), bad))
	if fail.Error != "LEASE_NOT_FOUND" || point(t, m, "x") != nil {
		t.Fatal(fail)
	}
}
func TestLeaseReacquisitionFencesOldHolder(t *testing.T) {
	f := vfs.NewMem()
	m := store(t, f, "db")
	id := register(t, m, 1)
	lease := grant(t, m, id, 1, 1000)
	own := opPut("owner", "one")
	own.GetPut().Lease = lease
	apply(t, m, txn(id, 2, own))
	token := point(t, m, "owner").ModRevision
	ok(t, m.Checkpoint("cp"))
	f.Crash()
	m = store(t, f, "db")
	defer m.Close()
	leases, e := m.Leases()
	ok(t, e)
	if leases[lease] != 1000 {
		t.Fatal(leases)
	}
	apply(t, m, expire(lease, 1002))
	next := grant(t, m, id, 3, 1000)
	own = opPut("owner", "two")
	own.GetPut().Lease = next
	apply(t, m, txn(id, 4, own))
	if token == point(t, m, "owner").ModRevision {
		t.Fatal("reused fence")
	}
	check := txn(id, 5, opPut("run", "stale"))
	check.GetTxn().Compare = []*pb.Compare{{Key: []byte("owner"), Target: pb.CompareTarget_MOD, Revision: token}}
	if apply(t, m, check).GetTxn().Succeeded || point(t, m, "run") != nil {
		t.Fatal("stale owner wrote")
	}
	r := apply(t, m, &pb.Command{TimestampMs: 1100, Operation: &pb.Command_Revoke{Revoke: &pb.LeaseRevokeRequest{Id: next, Session: sess(id, 6)}}})
	if r.GetRevoke().Deleted != 1 || point(t, m, "owner") != nil {
		t.Fatal(r)
	}
}
func TestSessionFirstReplySurvivesReplayAndAck(t *testing.T) {
	f := vfs.NewMem()
	m := store(t, f, "db")
	id := register(t, m, 1000)
	first := txn(id, 1, opPut("k", "one"))
	first.TimestampMs = 1001
	r1 := apply(t, m, first)
	third := txn(id, 3, opPut("k", "three"))
	third.GetTxn().Session.AckedSeq = 0
	r3 := apply(t, m, third)
	ok(t, m.Checkpoint("cp"))
	f.Crash()
	m = store(t, f, "db")
	defer m.Close()
	if !proto.Equal(r1, apply(t, m, first)) || point(t, m, "k").Version != 2 {
		t.Fatal("duplicate after restart")
	}
	second := txn(id, 2, opPut("k", "two"))
	apply(t, m, second)
	if !proto.Equal(r3, apply(t, m, third)) || string(point(t, m, "k").Value) != "two" || m.Revision() != 3 {
		t.Fatal("out of order reply lost")
	}
	if r := apply(t, m, first); r.Error != "SEQUENCE_ACKED" || m.Revision() != 3 {
		t.Fatal(r)
	}
	if _, ok, e := m.db.Get(reply(id, 1)); e != nil || ok {
		t.Fatal("reply was not collected", e)
	}
}
func TestSessionExpiryUsesEntryTime(t *testing.T) {
	var prior *pb.Result
	for range 2 {
		m, err := Open(vfs.NewMem(), "db", Options{SessionTTLMillis: 50})
		ok(t, err)
		id := register(t, m, 1000)
		req := txn(id, 1, opPut("s", "v"))
		req.TimestampMs = 1049
		apply(t, m, req)
		req = txn(id, 2, opPut("s", "late"))
		req.TimestampMs = 1099
		r := apply(t, m, req)
		if r.Error != "SESSION_EXPIRED" || m.Revision() != 1 || string(point(t, m, "s").Value) != "v" {
			t.Fatal(r)
		}
		if prior != nil && !proto.Equal(prior, r) {
			t.Fatal("replicas differ")
		}
		req.TimestampMs = 900
		if apply(t, m, req).Error != "SESSION_EXPIRED" {
			t.Fatal("revived expired session")
		}
		if _, found, e := m.db.Get(reply(id, 1)); e != nil || found {
			t.Fatal("expired session still retains reply")
		}
		prior = r
		ok(t, m.Close())
	}
}
func TestRejectInvalidSessionHeader(t *testing.T) {
	m := store(t, vfs.NewMem(), "db")
	defer m.Close()
	for _, s := range []*pb.Session{nil, {}, {ClientId: 1}, {ClientId: 1, Seq: 1, AckedSeq: 1}} {
		c := txn(1, 1, opPut("x", "x"))
		c.GetTxn().Session = s
		if m.Validate(c) == nil {
			t.Fatal("invalid session accepted", s)
		}
	}
}

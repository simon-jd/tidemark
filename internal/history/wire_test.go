package history

import (
	"math/rand/v2"
	"testing"
	"time"

	"github.com/simon-jd/tidemark/kv"
	pb "github.com/simon-jd/tidemark/proto/tidemark/v1"
	"github.com/simon-jd/tidemark/vfs"
	"google.golang.org/protobuf/proto"
)

func TestWireAgainstMachine(t *testing.T) {
	db, e := kv.Open(vfs.NewMem(), "db", kv.Options{})
	if e != nil {
		t.Fatal(e)
	}
	defer db.Close()
	var idx, seq uint64
	apply := func(c *pb.Command) *pb.Result {
		idx++
		if e := db.Validate(c); e != nil {
			t.Fatal(e)
		}
		raw, e := proto.Marshal(c)
		if e != nil {
			t.Fatal(e)
		}
		r, e := db.Apply(idx, raw)
		if e != nil || r.Error != "" {
			t.Fatal(r, e)
		}
		return r
	}
	id := apply(&pb.Command{Operation: &pb.Command_RegisterSession{RegisterSession: &pb.RegisterSessionRequest{}}}).GetRegisterSession().ClientId
	txn := func(q *pb.TxnRequest) *pb.TxnResponse {
		seq++
		q.Session = &pb.Session{ClientId: id, Seq: seq, AckedSeq: seq - 1}
		return apply(&pb.Command{Operation: &pb.Command_Txn{Txn: q}}).GetTxn()
	}
	if !txn(Bootstrap()).Succeeded {
		t.Fatal("bank initialization")
	}
	rand := rand.New(rand.NewPCG(1, 2))
	seen := [2]Snapshot{Initial(), Initial()}
	var log []Record
	for i := range 320 {
		client := i % 2
		op := Generate(rand, seen[client], rand.IntN(2) == 1)
		var a Answer
		if op.ReadOnly() {
			r, err := db.Range(op.Read())
			if err != nil {
				t.Fatal(err)
			}
			a, e = op.ReadResult(r)
		} else {
			a, e = op.WriteResult(txn(op.Txn()))
		}
		if e != nil {
			t.Fatal(e)
		}
		seen[client].Observe(op, a)
		log = append(log, Record{client, int64(i * 2), int64(i*2 + 1), op, a})
	}
	got, e := db.Range(All())
	if e != nil {
		t.Fatal(e)
	}
	end, e := Decode(got)
	if e != nil {
		t.Fatal(e)
	}
	if _, e = Check(Initial(), log, end, time.Second); e != nil {
		t.Fatal(e)
	}
}

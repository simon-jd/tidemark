package history

import (
	"errors"
	"testing"
	"time"
)

func TestRealTimeAndAcknowledgedVersions(t *testing.T) {
	before := Initial()
	after := before
	after.Reg[0] = Cell{7, 1}
	w := Record{Client: 0, Call: 1, Return: 4, In: Op{Kind: Put, Key: 0, Value: 7}, Out: Answer{Written: true}}
	get := Record{Client: 1, Call: 2, Return: 3, In: Op{Kind: Get, Key: 0}}
	s, e := Check(before, []Record{w, get}, after, time.Second)
	if e != nil || s.Histories != 1 || s.Writes != 1 {
		t.Fatal(s, e)
	}
	get.Call = 5
	get.Return = 6
	if _, e = Check(before, []Record{w, get}, after, time.Second); !errors.Is(e, ErrIllegal) {
		t.Fatalf("stale read %v", e)
	}
	if _, e = Check(before, []Record{w}, before, time.Second); !errors.Is(e, ErrAck) {
		t.Fatalf("lost write %v", e)
	}
	after.Reg[0].Version = 2
	if _, e = Check(before, []Record{w}, after, time.Second); !errors.Is(e, ErrAck) {
		t.Fatalf("duplicated write %v", e)
	}
}

func TestMoneyAndWholeState(t *testing.T) {
	before := Initial()
	op := Op{Kind: Transfer, From: 0, To: 1, Amount: 5, Source: before.Bank[0], Dest: before.Bank[1]}
	after := before
	after.Bank[0] = Cell{95, 2}
	after.Bank[1] = Cell{105, 2}
	bank := Record{Call: 2, Return: 5, In: op, Out: Answer{Written: true, Bank: after.Bank}}
	q := Record{Client: 2, Call: 6, Return: 7, In: Op{Kind: Scan}, Out: Answer{Bank: after.Bank}}
	if _, e := Check(before, []Record{bank, q}, after, time.Second); e != nil {
		t.Fatal(e)
	}
	q.Out.Bank = before.Bank
	if _, e := Check(before, []Record{bank, q}, after, time.Second); !errors.Is(e, ErrIllegal) {
		t.Fatalf("stale balances %v", e)
	}
	q.Out.Bank[0].Value++
	if _, e := Check(before, []Record{bank, q}, after, time.Second); !errors.Is(e, ErrTotal) {
		t.Fatalf("broken total %v", e)
	}
}

func TestCompareAndSwapAndResponseChecks(t *testing.T) {
	before := Initial()
	before.Reg[2] = Cell{30, 2}
	w := Record{Call: 1, Return: 2, In: Op{Kind: CAS, Key: 2, Expect: 1, Value: 9}, Out: Answer{Cell: before.Reg[2]}}
	if _, e := Check(before, []Record{w}, before, time.Second); e != nil {
		t.Fatal(e)
	}
	w.In.Expect = 2
	if _, e := Check(before, []Record{w}, before, time.Second); !errors.Is(e, ErrIllegal) {
		t.Fatalf("false refusal: %v", e)
	}
	w.In.Expect = 1
	before.Reg[2].Value++
	if _, e := Check(before, []Record{w}, before, time.Second); !errors.Is(e, ErrIllegal) {
		t.Fatalf("wrong previous value: %v", e)
	}
}

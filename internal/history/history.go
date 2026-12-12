// Package history contains independent sequential specifications shared by the
// virtual scheduler and the process harness. Versions are observable. They
// distinguish a replay from a second write of the very same value.
package history

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"time"

	"github.com/anishathalye/porcupine"
)

const Registers = 8
const Accounts = 5
const Total = 500
const Segment = 64

type Cell struct{ Value, Version uint64 }
type Balances [Accounts]Cell
type Snapshot struct {
	Reg  [Registers]Cell
	Bank Balances
}

func Initial() Snapshot {
	s := Snapshot{}
	for i := range s.Bank {
		s.Bank[i] = Cell{Total / Accounts, 1}
	}
	return s
}

func (b Balances) Valid() bool {
	var total uint64
	for _, a := range b {
		if a.Version == 0 || a.Value > Total {
			return false
		}
		total += a.Value
	}
	return total == Total
}
func (b Balances) generation() uint64 {
	var n uint64
	for _, v := range b {
		n += v.Version
	}
	return n
}

type Kind uint8

const (
	Get Kind = iota
	Put
	CAS
	Scan
	Transfer
)

type Op struct {
	Kind                  Kind
	Key, From, To         int
	Expect, Value, Amount uint64
	Source, Dest          Cell
}
type Answer struct {
	// Reads and failed compares report the current cell. Writes report the
	// cell immediately before the write. Transfers return a post-branch scan.
	Cell    Cell
	Bank    Balances
	Written bool
}
type Record struct {
	Client       int
	Call, Return int64
	In           Op
	Out          Answer
}
type Stats struct {
	Histories, Timeouts, Writes, RegisterOps, AccountOps int
}

var (
	ErrIllegal = errors.New("nonlinearizable history")
	ErrUnknown = errors.New("Porcupine timeout")
	ErrTotal   = errors.New("account conservation violated")
	ErrAck     = errors.New("acknowledged mutations disagree with final versions")
)

func (o Op) ReadOnly() bool { return o.Kind == Get || o.Kind == Scan }
func (o Op) Ledger() bool   { return o.Kind == Scan || o.Kind == Transfer }

// The generator uses only this client's last observation. A CAS or transfer
// can race another writer, allowing both success and refusal to be checked.
func Generate(rng *rand.Rand, seen Snapshot, ledger bool) Op {
	if ledger {
		from := rng.IntN(Accounts)
		to := (from + 1 + rng.IntN(Accounts-1)) % Accounts
		src, dst := seen.Bank[from], seen.Bank[to]
		if rng.IntN(5) == 0 || src.Value == 0 {
			return Op{Kind: Scan}
		}
		return Op{Kind: Transfer, From: from, To: to, Source: src, Dest: dst, Amount: 1 + rng.Uint64N(min(src.Value, 9))}
	}
	key := rng.IntN(Registers)
	return Op{Kind: Kind(rng.IntN(3)), Key: key, Expect: seen.Reg[key].Version, Value: rng.Uint64()}
}
func (s *Snapshot) Observe(o Op, a Answer) {
	if o.Ledger() {
		s.Bank = a.Bank
		return
	}
	v := a.Cell
	if a.Written {
		v = Cell{o.Value, v.Version + 1}
	}
	s.Reg[o.Key] = v
}

func registerStep(state, input, output any) (bool, any) {
	v, o, a := state.(Cell), input.(Op), output.(Answer)
	write := o.Kind == Put || o.Kind == CAS && v.Version == o.Expect
	if v != a.Cell || write != a.Written {
		return false, state
	}
	if write {
		return true, Cell{o.Value, v.Version + 1}
	}
	return true, state
}
func ledgerStep(state, input, output any) (bool, any) {
	b, o, a := state.(Balances), input.(Op), output.(Answer)
	write := o.Kind == Transfer && b[o.From].Version == o.Source.Version && b[o.To].Version == o.Dest.Version
	if write != a.Written {
		return false, state
	}
	if write {
		src, dst := b[o.From], b[o.To]
		if src != o.Source || dst != o.Dest || src.Value < o.Amount || o.Amount == 0 || o.From == o.To {
			return false, state
		}
		b[o.From] = Cell{src.Value - o.Amount, src.Version + 1}
		b[o.To] = Cell{dst.Value + o.Amount, dst.Version + 1}
	}
	return b == a.Bank, b
}

func (s *Stats) verify(name string, model porcupine.Model, ops []porcupine.Operation, timeout time.Duration) error {
	s.Histories++
	switch porcupine.CheckOperationsTimeout(model, ops, timeout) {
	case porcupine.Ok:
		return nil
	case porcupine.Unknown:
		s.Timeouts++
		return fmt.Errorf("%w in %s (%d ops)", ErrUnknown, name, len(ops))
	default:
		return fmt.Errorf("%w in %s (%d ops)", ErrIllegal, name, len(ops))
	}
}

// Check consumes one quiescent epoch including the independent end scan.
// Register partitions are disjoint. Account operations always use one model
// for all five cells. Only a gap without outstanding calls can split it.
func Check(start Snapshot, log []Record, end Snapshot, timeout time.Duration) (Stats, error) {
	var stats Stats
	var regs [Registers][]porcupine.Operation
	var ledger []porcupine.Operation
	expected := start
	last := int64(0)
	if !start.Bank.Valid() || !end.Bank.Valid() {
		return stats, ErrTotal
	}
	for _, r := range log {
		if r.Call > r.Return {
			return stats, errors.New("invalid call interval")
		}
		p := porcupine.Operation{Call: r.Call, Return: r.Return, ClientId: r.Client, Input: r.In, Output: r.Out}
		last = max(last, r.Return)
		if r.Out.Written {
			stats.Writes++
		}
		if r.In.Ledger() {
			if !r.Out.Bank.Valid() {
				return stats, ErrTotal
			}
			stats.AccountOps++
			ledger = append(ledger, p)
			if r.Out.Written {
				expected.Bank[r.In.From].Version++
				expected.Bank[r.In.To].Version++
			}
		} else {
			stats.RegisterOps++
			i := r.In.Key
			regs[i] = append(regs[i], p)
			if r.Out.Written {
				expected.Reg[i].Version++
			}
		}
	}
	for i, v := range end.Reg {
		if v.Version != expected.Reg[i].Version {
			return stats, fmt.Errorf("%w on register %d expected %d, got %d", ErrAck, i, expected.Reg[i].Version, v.Version)
		}
		if len(regs[i]) == 0 {
			if v != start.Reg[i] {
				return stats, ErrAck
			}
			continue
		}
		regs[i] = append(regs[i], porcupine.Operation{Call: last + 1, Return: last + 2, Input: Op{Kind: Get, Key: i}, Output: Answer{Cell: v}})
		model := porcupine.Model{Init: func() any { return start.Reg[i] }, Step: registerStep}
		if err := stats.verify(fmt.Sprintf("register %d", i), model, regs[i], timeout); err != nil {
			return stats, err
		}
	}
	for i, v := range end.Bank {
		if v.Version != expected.Bank[i].Version {
			return stats, fmt.Errorf("%w on account %d expected %d, got %d", ErrAck, i, expected.Bank[i].Version, v.Version)
		}
	}
	if len(ledger) == 0 {
		if end.Bank != start.Bank {
			return stats, ErrAck
		}
		return stats, nil
	}
	slices.SortFunc(ledger, func(a, b porcupine.Operation) int {
		if a.Call < b.Call {
			return -1
		}
		if a.Call > b.Call {
			return 1
		}
		return 0
	})
	ledger = append(ledger, porcupine.Operation{Call: last + 1, Return: last + 2, Input: Op{Kind: Scan}, Output: Answer{Bank: end.Bank}})
	bank := start.Bank
	for len(ledger) > 0 {
		stop := 0
		latest := int64(-1)
		for stop < len(ledger) {
			if stop >= Segment && latest < ledger[stop].Call {
				break
			}
			latest = max(latest, ledger[stop].Return)
			stop++
		}
		model := porcupine.Model{Init: func() any { return bank }, Step: ledgerStep}
		if err := stats.verify("all five accounts", model, ledger[:stop], timeout); err != nil {
			return stats, err
		}
		// Each successful transfer increases the sum of versions by exactly two.
		// A checked segment therefore has a unique final state, even if replies
		// arrived out of order.
		for _, p := range ledger[:stop] {
			b := p.Output.(Answer).Bank
			if b.generation() > bank.generation() {
				bank = b
			}
		}
		ledger = ledger[stop:]
	}
	return stats, nil
}

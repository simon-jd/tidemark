// Package kv applies a committed log in index order. All wall-clock input
// is carried by log entries. The owner serializes calls to Machine.
package kv

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"

	"github.com/simon-jd/tidemark/engine"
	pb "github.com/simon-jd/tidemark/proto/tidemark/v1"
	"github.com/simon-jd/tidemark/vfs"
	"google.golang.org/protobuf/proto"
)

const (
	metaKey byte = iota
	sessionKey
	replyKey
	leaseKey
	attachmentKey
	userKey
)

var (
	order         = binary.BigEndian
	metadata      = []byte{metaKey}
	encoding      = proto.MarshalOptions{Deterministic: true}
	ErrNotDurable = errors.New("requested index is ahead of durable application state")
)

func key(prefix byte, id uint64) []byte     { return order.AppendUint64([]byte{prefix}, id) }
func dataKey(k []byte) []byte               { return append([]byte{userKey}, k...) }
func attachment(id uint64, k []byte) []byte { return append(key(attachmentKey, id), k...) }
func ordinal(n uint64) []byte               { return order.AppendUint64(nil, n) }

type Options struct {
	Engine           engine.Options
	MaxKeyBytes      int
	MaxValueBytes    int
	MaxEntryBytes    int
	SessionTTLMillis uint64
}

func (o *Options) defaults() {
	o.Engine.DisableWAL = true
	if o.MaxKeyBytes == 0 {
		o.MaxKeyBytes = 4 << 10
	}
	if o.MaxValueBytes == 0 {
		o.MaxValueBytes = 1 << 20
	}
	if o.MaxEntryBytes == 0 {
		o.MaxEntryBytes = 1536 << 10
	}
	if o.SessionTTLMillis == 0 {
		o.SessionTTLMillis = 3600000
	}
}

type Machine struct {
	opts                     Options
	db                       *engine.DB
	applied, revision, clock uint64
}

func Open(f vfs.FS, dir string, opts Options) (*Machine, error) {
	opts.defaults()
	if opts.MaxKeyBytes < 1 || opts.MaxEntryBytes < 1 || opts.MaxValueBytes < 1 {
		return nil, errors.New("invalid KV size limit")
	}
	db, e := engine.Open(f, dir, opts.Engine)
	if e != nil {
		return nil, e
	}
	m := &Machine{opts: opts, db: db}
	b, found, e := db.Get(metadata)
	if e != nil {
		db.Close()
		return nil, e
	}
	if found {
		if len(b) != 24 {
			db.Close()
			return nil, errors.New("corrupt KV metadata")
		}
		m.applied = order.Uint64(b)
		m.revision = order.Uint64(b[8:])
		m.clock = order.Uint64(b[16:])
	}
	return m, nil
}
func (m *Machine) Applied() uint64             { return m.applied }
func (m *Machine) Revision() uint64            { return m.revision }
func (m *Machine) Close() error                { return m.db.Close() }
func (m *Machine) Err() error                  { return m.db.Err() }
func (m *Machine) Checkpoint(dst string) error { return m.db.Checkpoint(dst) }
func (m *Machine) DurableApplied() (uint64, error) {
	b, ok, e := m.db.GetDurable(metadata)
	if e != nil || !ok {
		return 0, e
	}
	if len(b) != 24 {
		return 0, errors.New("corrupt durable metadata")
	}
	return order.Uint64(b), nil
}
func (m *Machine) CanCompact(index uint64) error {
	n, e := m.DurableApplied()
	if e != nil {
		return e
	}
	if index > n {
		return ErrNotDurable
	}
	return nil
}

// Hash covers the ordered public keyspace, including versions and leases.
// Length-prefix both fields so concatenation cannot hide key boundaries.
func (m *Machine) Hash() (string, error) {
	h := sha256.New()
	e := m.db.Scan([]byte{userKey}, []byte{userKey + 1}, func(k, v []byte) bool {
		var size [8]byte
		for _, x := range [][]byte{k, v} {
			order.PutUint64(size[:], uint64(len(x)))
			h.Write(size[:])
			h.Write(x)
		}
		return true
	})
	if e != nil {
		return "", e
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// Apply publishes user data, metadata and the durable replay position in
// one engine batch. A non-nil Go error is fatal. A deterministic rejection
// still advances the log and is sent back as a Result.Error.
func (m *Machine) Apply(index uint64, data []byte) (*pb.Result, error) {
	if index != m.applied+1 {
		return nil, fmt.Errorf("KV log gap: expected %d, got %d", m.applied+1, index)
	}
	clock, rev := m.clock, m.revision
	b := new(engine.Batch)
	var result *pb.Result
	if len(data) != 0 {
		cmd := new(pb.Command)
		if err := proto.Unmarshal(data, cmd); err != nil {
			return nil, err
		}
		if err := m.Validate(cmd); err != nil {
			return nil, fmt.Errorf("invalid committed command: %w", err)
		}
		clock = max(clock, cmd.TimestampMs)
		var err error
		result, rev, err = m.execute(b, index, clock, cmd)
		if err != nil {
			return nil, err
		}
	}
	meta := order.AppendUint64(ordinal(index), rev)
	meta = order.AppendUint64(meta, clock)
	b.Set(metadata, meta)
	if err := m.db.Apply(b); err != nil {
		return nil, err
	}
	m.applied, m.revision, m.clock = index, rev, clock
	return result, nil
}

func (m *Machine) execute(b *engine.Batch, index, now uint64, c *pb.Command) (*pb.Result, uint64, error) {
	if c.GetRegisterSession() != nil {
		return &pb.Result{Response: &pb.Result_RegisterSession{RegisterSession: &pb.RegisterSessionResponse{ClientId: index, TtlMs: m.opts.SessionTTLMillis}}}, m.revision, nil
	}
	return m.transaction(b, c.GetTxn())
}

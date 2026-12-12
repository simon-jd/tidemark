// Package raft implements a single-owner Raft state machine. It never reads a
// clock, performs I/O, or starts a goroutine. All input comes through the
// Node methods. Treat messages and entry payloads as immutable.
package raft

import "errors"

// IDs, terms, and log indexes start at one. Zero means absent.
type Role uint8

const (
	Follower Role = iota
	PreCandidate
	Candidate
	Leader
)

func (r Role) String() string {
	switch r {
	case Follower:
		return "follower"
	case PreCandidate:
		return "pre-candidate"
	case Candidate:
		return "candidate"
	case Leader:
		return "leader"
	}
	return "unknown"
}

type MessageType uint8

const (
	MsgPreVote MessageType = iota + 1
	MsgPreVoteResp
	MsgVote
	MsgVoteResp
	MsgApp
	MsgAppResp
	MsgHeartbeat
	MsgHeartbeatResp
	MsgSnap
	MsgSnapResp
	MsgTimeoutNow
)

func (m MessageType) String() string {
	switch m {
	case MsgPreVote:
		return "pre-vote"
	case MsgPreVoteResp:
		return "pre-vote-response"
	case MsgVote:
		return "vote"
	case MsgVoteResp:
		return "vote-response"
	case MsgApp:
		return "append"
	case MsgAppResp:
		return "append-response"
	case MsgHeartbeat:
		return "heartbeat"
	case MsgHeartbeatResp:
		return "heartbeat-response"
	case MsgSnap:
		return "snapshot"
	case MsgSnapResp:
		return "snapshot-response"
	case MsgTimeoutNow:
		return "timeout-now"
	}
	return "unknown"
}

type EntryKind uint8

const (
	// A normal entry with an empty payload is a leadership barrier (no-op).
	EntryNormal EntryKind = iota
	EntryConfig
)

type Entry struct {
	Index, Term uint64
	Data        []byte
	Kind        EntryKind
}

type HardState struct{ Term, Vote, Commit uint64 }

// Snapshot describes an immutable, durably stored checkpoint. The core
// never loads checkpoint bytes into memory.
type Snapshot struct {
	Index, Term      uint64
	Voters, Learners []uint64
}

type Message struct {
	Type                   MessageType
	From, To, Term         uint64
	Index, LogTerm, Commit uint64
	Hint, HintTerm, ReadID uint64
	Reject, Force          bool
	Entries                []Entry
	Snapshot               *Snapshot
}

type Config struct {
	ID uint64
	// Bootstrap sets are used only in the absence of durable configuration.
	Peers    []uint64
	Learners []uint64
	// KnownPeers holds preconfigured IDs for prospective replication routes.
	// It grants no voting rights and does not change the quorum.
	KnownPeers []uint64
	Seed       uint64
	// Restore these four fields as a unit. Entries contains the contiguous
	// suffix after Snapshot. Applied is the durable state-machine index.
	HardState HardState
	Entries   []Entry
	Snapshot  Snapshot
	Applied   uint64
	// Zero selects defaults (10..20 election ticks, 1 heartbeat tick,
	// 8 in-flight appends, 256 KiB per append with a one-entry minimum).
	ElectionTick, HeartbeatTick, MaxInflight, MaxBytes int
}

type Status struct {
	ID, Term, Vote, Leader, Commit, Applied, LastIndex, FirstIndex, Stable uint64
	Role                                                                   Role
}

type ReadState struct {
	Index   uint64
	Context []byte
	Err     error
}

// Ready is immutable and belongs to one call of Advance. Immediate may be
// handed to the transport while saving Entries and HardState. All Messages
// must wait for successful durability, including a pending Snapshot. Apply
// CommittedEntries and serve ReadStates in that order before calling Advance.
// On a storage error the owner must stop the node without sending Messages.
type Ready struct {
	HardState           HardState
	Entries             []Entry
	Immediate, Messages []Message
	CommittedEntries    []Entry
	Snapshot            *Snapshot
	ReadStates          []ReadState
	generation          uint64
}

var (
	ErrNotLeader         = errors.New("raft: not leader")
	ErrTransfer          = errors.New("raft: leadership transfer in progress")
	ErrInvalidPeer       = errors.New("raft: invalid peer")
	ErrInvalidMessage    = errors.New("raft: invalid message")
	ErrCommittedConflict = errors.New("raft: conflicting committed entry")
	ErrCompact           = errors.New("raft: compact index outside applied log")
)

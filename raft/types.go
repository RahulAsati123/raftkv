// Package raft implements the Raft consensus algorithm (Ongaro & Ousterhout,
// "In Search of an Understandable Consensus Algorithm", 2014).
//
// The package is transport- and storage-agnostic: peers talk through the
// Transport interface and durable state goes through the Storage interface,
// so the same code runs over an in-memory simulated network in tests and over
// gRPC in the real server.
package raft

import "context"

// LogEntry is one slot of the replicated log. Command is opaque to Raft; the
// service on top (the key-value store) decides how to encode it.
type LogEntry struct {
	Term    int
	Index   int
	Command []byte
}

// RequestVoteArgs is sent by candidates to gather votes (Raft paper, Fig. 2).
type RequestVoteArgs struct {
	Term         int
	CandidateID  int
	LastLogIndex int
	LastLogTerm  int
}

type RequestVoteReply struct {
	Term        int
	VoteGranted bool
}

// AppendEntriesArgs replicates log entries and doubles as the heartbeat.
type AppendEntriesArgs struct {
	Term         int
	LeaderID     int
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []LogEntry
	LeaderCommit int
}

// AppendEntriesReply carries the "fast backup" hint from section 5.3 of the
// paper: on a mismatch the follower reports the conflicting term and the first
// index it holds for that term, so the leader can skip a whole term per round
// trip instead of one entry.
type AppendEntriesReply struct {
	Term    int
	Success bool
	// ConflictTerm is -1 when the follower's log is simply too short.
	ConflictTerm  int
	ConflictIndex int
}

// InstallSnapshotArgs ships the leader's snapshot to a follower that has
// fallen behind the start of the leader's (compacted) log.
type InstallSnapshotArgs struct {
	Term              int
	LeaderID          int
	LastIncludedIndex int
	LastIncludedTerm  int
	Data              []byte
}

type InstallSnapshotReply struct {
	Term int
}

// Transport sends RPCs to other peers. Implementations must return an error
// when the peer cannot be reached; Raft treats every error the same way
// (the message was lost) and retries later.
type Transport interface {
	RequestVote(ctx context.Context, peer int, args *RequestVoteArgs) (*RequestVoteReply, error)
	AppendEntries(ctx context.Context, peer int, args *AppendEntriesArgs) (*AppendEntriesReply, error)
	InstallSnapshot(ctx context.Context, peer int, args *InstallSnapshotArgs) (*InstallSnapshotReply, error)
}

// Storage durably saves Raft's state and the service's snapshot. SaveState
// must be atomic: after a crash, ReadState and ReadSnapshot return either the
// old pair or the new pair, never a mix.
type Storage interface {
	// SaveState stores state and, if snapshot is non-nil, replaces the snapshot.
	SaveState(state []byte, snapshot []byte) error
	ReadState() ([]byte, error)
	ReadSnapshot() ([]byte, error)
	StateSize() int
}

// ApplyMsg is delivered on the apply channel, in log order, once an entry is
// committed (CommandValid) or when the service must reset itself from a
// snapshot (SnapshotValid).
type ApplyMsg struct {
	CommandValid bool
	Command      []byte
	CommandIndex int
	CommandTerm  int

	SnapshotValid bool
	Snapshot      []byte
	SnapshotIndex int
	SnapshotTerm  int
}

package raft

import (
	"bytes"
	"context"
	"encoding/gob"
	"fmt"
	"log"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"
)

type role int

const (
	follower role = iota
	candidate
	leader
)

func (r role) String() string {
	return [...]string{"follower", "candidate", "leader"}[r]
}

// Config holds timing parameters. Election timeouts must be several times the
// heartbeat interval so a healthy leader is never deposed by accident.
type Config struct {
	HeartbeatInterval  time.Duration
	ElectionTimeoutMin time.Duration
	ElectionTimeoutMax time.Duration
	RPCTimeout         time.Duration
	// MaxEntriesPerAppend caps the batch size of one AppendEntries RPC.
	MaxEntriesPerAppend int
	Logger              *log.Logger // nil disables debug logging
}

func DefaultConfig() Config {
	return Config{
		HeartbeatInterval:   50 * time.Millisecond,
		ElectionTimeoutMin:  300 * time.Millisecond,
		ElectionTimeoutMax:  600 * time.Millisecond,
		RPCTimeout:          200 * time.Millisecond,
		MaxEntriesPerAppend: 512,
	}
}

// Raft is one peer. All fields below mu are guarded by it.
type Raft struct {
	mu      sync.Mutex
	me      int
	n       int // cluster size
	trans   Transport
	storage Storage
	applyCh chan<- ApplyMsg
	cfg     Config
	dead    int32

	// Persistent state (Fig. 2). log[0] is a sentinel holding the index and
	// term of the last entry covered by the snapshot (0/0 with no snapshot),
	// so log[i].Index == log[0].Index + i.
	currentTerm int
	votedFor    int
	log         []LogEntry

	// Volatile state.
	role        role
	leaderID    int
	commitIndex int
	lastApplied int
	nextIndex   []int
	matchIndex  []int

	electionDeadline time.Time
	snapshot         []byte // latest snapshot, sent to lagging followers

	// pendingSnap is a snapshot the applier must hand to the service before
	// any later entry (set by InstallSnapshot and at restart).
	pendingSnap *ApplyMsg

	applyCond  *sync.Cond
	replicateC []chan struct{} // per-peer "send now" signal, capacity 1
	stopC      chan struct{}

	// Group commit. Start appends to the in-memory log and sets unflushed;
	// the flusher goroutine writes many new entries with one fsync. Writes
	// to storage are ordered by version under persistMu, so an older encoded
	// state can never overwrite a newer one.
	unflushed bool
	flushC    chan struct{}
	version   uint64 // incremented for every encoded state (guarded by mu)
	persistMu sync.Mutex
	written   uint64 // highest version written to storage (guarded by persistMu)
}

// New creates a peer and starts its background goroutines. peers are numbered
// 0..n-1 and me is this peer's number. Committed entries are delivered on
// applyCh in log order.
func New(me, n int, trans Transport, storage Storage, applyCh chan<- ApplyMsg, cfg Config) (*Raft, error) {
	rf := &Raft{
		me:         me,
		n:          n,
		trans:      trans,
		storage:    storage,
		applyCh:    applyCh,
		cfg:        cfg,
		votedFor:   -1,
		log:        []LogEntry{{Index: 0, Term: 0}},
		leaderID:   -1,
		nextIndex:  make([]int, n),
		matchIndex: make([]int, n),
		replicateC: make([]chan struct{}, n),
		stopC:      make(chan struct{}),
		flushC:     make(chan struct{}, 1),
	}
	rf.applyCond = sync.NewCond(&rf.mu)
	if err := rf.restore(); err != nil {
		return nil, err
	}
	rf.resetElectionTimer()

	go rf.ticker()
	go rf.applier()
	go rf.flusher()
	for p := 0; p < n; p++ {
		if p != me {
			rf.replicateC[p] = make(chan struct{}, 1)
			go rf.replicator(p)
		}
	}
	return rf, nil
}

// ---------------------------------------------------------------------------
// Public API

// Start proposes a command. It returns immediately; there is no guarantee the
// command will ever be committed (the leader may lose leadership). The caller
// learns the outcome by watching applyCh for the returned index and checking
// that the term still matches.
func (rf *Raft) Start(command []byte) (index, term int, isLeader bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.role != leader || rf.killed() {
		return -1, rf.currentTerm, false
	}
	index = rf.lastIndex() + 1
	rf.log = append(rf.log, LogEntry{Term: rf.currentTerm, Index: index, Command: command})
	// Followers may receive the entry before it is on our disk (Raft paper,
	// section 10.2.1); we count ourselves toward a majority only once the
	// flusher has made it durable.
	rf.unflushed = true
	select {
	case rf.flushC <- struct{}{}:
	default:
	}
	rf.signalReplicators()
	return index, rf.currentTerm, true
}

// State reports the current term and whether this peer believes it is leader.
func (rf *Raft) State() (term int, isLeader bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.currentTerm, rf.role == leader
}

// LeaderHint returns the peer this node last heard from as leader, or -1.
func (rf *Raft) LeaderHint() int {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.role == leader {
		return rf.me
	}
	return rf.leaderID
}

// Snapshot tells Raft that the service has saved its state up to and
// including index, so the log up to there can be thrown away.
func (rf *Raft) Snapshot(index int, snapshot []byte) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if index <= rf.snapIndex() || index > rf.commitIndex {
		return
	}
	term := rf.entry(index).Term
	rf.log = append([]LogEntry{{Index: index, Term: term}}, rf.log[index-rf.snapIndex()+1:]...)
	rf.snapshot = snapshot
	rf.persist(snapshot)
	rf.debugf("snapshot through index %d (term %d)", index, term)
}

// PersistedSize is the size of the durable Raft state; the service compares
// it against its limit to decide when to snapshot.
func (rf *Raft) PersistedSize() int { return rf.storage.StateSize() }

// Kill stops the peer's goroutines. Further RPCs are rejected.
func (rf *Raft) Kill() {
	if atomic.CompareAndSwapInt32(&rf.dead, 0, 1) {
		close(rf.stopC)
		rf.mu.Lock()
		rf.applyCond.Broadcast()
		rf.mu.Unlock()
	}
}

func (rf *Raft) killed() bool { return atomic.LoadInt32(&rf.dead) == 1 }

// ---------------------------------------------------------------------------
// Log helpers (caller holds mu)

func (rf *Raft) snapIndex() int { return rf.log[0].Index }
func (rf *Raft) snapTerm() int  { return rf.log[0].Term }
func (rf *Raft) lastIndex() int { return rf.log[len(rf.log)-1].Index }
func (rf *Raft) lastTerm() int  { return rf.log[len(rf.log)-1].Term }

// entry returns the log entry at an absolute index; index must be within
// [snapIndex, lastIndex].
func (rf *Raft) entry(index int) LogEntry { return rf.log[index-rf.snapIndex()] }

// ---------------------------------------------------------------------------
// Persistence

type persistentState struct {
	CurrentTerm int
	VotedFor    int
	Log         []LogEntry
}

// persist saves term, vote and log. Must be called (with mu held) before
// replying to any RPC or sending any message that depends on the change.
func (rf *Raft) persist(snapshot []byte) {
	state, v := rf.encodeState()
	rf.unflushed = false
	rf.write(state, snapshot, v)
	// Everything in the log is now durable, including entries the flusher
	// had not reached yet.
	if rf.role == leader && rf.lastIndex() > rf.matchIndex[rf.me] {
		rf.matchIndex[rf.me] = rf.lastIndex()
		rf.advanceCommit()
	}
}

// encodeState serializes term, vote and log (caller holds mu).
func (rf *Raft) encodeState() ([]byte, uint64) {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(persistentState{rf.currentTerm, rf.votedFor, rf.log}); err != nil {
		panic(fmt.Sprintf("raft: encode state: %v", err))
	}
	rf.version++
	return buf.Bytes(), rf.version
}

// write saves an encoded state unless a newer one was already written.
// Lock order is mu -> persistMu; the flusher calls it without mu.
func (rf *Raft) write(state, snapshot []byte, v uint64) {
	rf.persistMu.Lock()
	defer rf.persistMu.Unlock()
	if v <= rf.written {
		return
	}
	if err := rf.storage.SaveState(state, snapshot); err != nil {
		// Continuing after a failed write could break safety (e.g. voting
		// twice in one term), so stop the process.
		panic(fmt.Sprintf("raft: persist: %v", err))
	}
	rf.written = v
}

// flusher implements group commit for the leader: it waits for unflushed
// entries, writes them all in one storage call outside mu (so Start and
// replication keep running during the fsync), then lets the leader count
// its own copy toward the commit majority.
func (rf *Raft) flusher() {
	for {
		select {
		case <-rf.stopC:
			return
		case <-rf.flushC:
		}
		rf.mu.Lock()
		if !rf.unflushed {
			rf.mu.Unlock()
			continue
		}
		state, v := rf.encodeState()
		rf.unflushed = false
		term, last := rf.currentTerm, rf.lastIndex()
		rf.mu.Unlock()

		rf.write(state, nil, v)

		rf.mu.Lock()
		if rf.role == leader && rf.currentTerm == term && last > rf.matchIndex[rf.me] {
			rf.matchIndex[rf.me] = last
			rf.advanceCommit()
		}
		rf.mu.Unlock()
	}
}

// persistIfChanged saves state only if the term, vote or log changed, so
// followers do not write to disk on every heartbeat.
func (rf *Raft) persistIfChanged(oldTerm, oldVote int, logChanged bool) {
	if logChanged || oldTerm != rf.currentTerm || oldVote != rf.votedFor {
		rf.persist(nil)
	}
}

func (rf *Raft) restore() error {
	data, err := rf.storage.ReadState()
	if err != nil {
		return err
	}
	if len(data) > 0 {
		var ps persistentState
		if err := gob.NewDecoder(bytes.NewReader(data)).Decode(&ps); err != nil {
			return fmt.Errorf("raft: decode state: %w", err)
		}
		rf.currentTerm, rf.votedFor, rf.log = ps.CurrentTerm, ps.VotedFor, ps.Log
	}
	if rf.snapshot, err = rf.storage.ReadSnapshot(); err != nil {
		return err
	}
	if rf.snapIndex() > 0 {
		// The service restarts empty; hand it the snapshot first.
		rf.pendingSnap = &ApplyMsg{
			SnapshotValid: true, Snapshot: rf.snapshot,
			SnapshotIndex: rf.snapIndex(), SnapshotTerm: rf.snapTerm(),
		}
		rf.commitIndex = rf.snapIndex()
	}
	return nil
}

// ---------------------------------------------------------------------------
// Role changes (caller holds mu)

func (rf *Raft) becomeFollower(term int) {
	if term > rf.currentTerm {
		rf.currentTerm = term
		rf.votedFor = -1
	}
	if rf.role != follower {
		rf.debugf("-> follower (term %d)", rf.currentTerm)
	}
	rf.role = follower
}

func (rf *Raft) becomeLeader() {
	if rf.unflushed {
		rf.persist(nil) // rare: entries from an earlier leadership not yet flushed
	}
	rf.role = leader
	rf.leaderID = rf.me
	for p := range rf.nextIndex {
		rf.nextIndex[p] = rf.lastIndex() + 1
		rf.matchIndex[p] = 0
	}
	rf.matchIndex[rf.me] = rf.lastIndex()
	rf.debugf("-> LEADER (term %d, last index %d)", rf.currentTerm, rf.lastIndex())
	rf.signalReplicators() // assert leadership right away
}

func (rf *Raft) resetElectionTimer() {
	spread := rf.cfg.ElectionTimeoutMax - rf.cfg.ElectionTimeoutMin
	rf.electionDeadline = time.Now().Add(rf.cfg.ElectionTimeoutMin + time.Duration(rand.Int63n(int64(spread)+1)))
}

// ---------------------------------------------------------------------------
// Background loops

// ticker starts elections when no leader has been heard from, and makes the
// leader send heartbeats.
func (rf *Raft) ticker() {
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	lastBeat := time.Time{}
	for {
		select {
		case <-rf.stopC:
			return
		case now := <-tick.C:
			rf.mu.Lock()
			switch {
			case rf.role == leader:
				if now.Sub(lastBeat) >= rf.cfg.HeartbeatInterval {
					lastBeat = now
					rf.signalReplicators()
				}
			case now.After(rf.electionDeadline):
				rf.startElection()
			}
			rf.mu.Unlock()
		}
	}
}

// applier is the only goroutine that writes to applyCh, which keeps
// snapshots and entries in order. It never holds mu while sending.
func (rf *Raft) applier() {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	for !rf.killed() {
		if s := rf.pendingSnap; s != nil {
			rf.pendingSnap = nil
			if s.SnapshotIndex > rf.lastApplied {
				rf.mu.Unlock()
				if !rf.send(*s) {
					rf.mu.Lock()
					return
				}
				rf.mu.Lock()
				if s.SnapshotIndex > rf.lastApplied {
					rf.lastApplied = s.SnapshotIndex
				}
			}
			continue
		}
		if rf.lastApplied < rf.commitIndex && rf.lastApplied >= rf.snapIndex() {
			from, to := rf.lastApplied+1, rf.commitIndex
			msgs := make([]ApplyMsg, 0, to-from+1)
			for i := from; i <= to; i++ {
				e := rf.entry(i)
				msgs = append(msgs, ApplyMsg{CommandValid: true, Command: e.Command, CommandIndex: i, CommandTerm: e.Term})
			}
			rf.mu.Unlock()
			for _, m := range msgs {
				if !rf.send(m) {
					rf.mu.Lock()
					return
				}
			}
			rf.mu.Lock()
			if to > rf.lastApplied {
				rf.lastApplied = to
			}
			continue
		}
		rf.applyCond.Wait()
	}
}

func (rf *Raft) send(m ApplyMsg) bool {
	select {
	case rf.applyCh <- m:
		return true
	case <-rf.stopC:
		return false
	}
}

// ---------------------------------------------------------------------------
// Elections

func (rf *Raft) startElection() {
	rf.role = candidate
	rf.currentTerm++
	rf.votedFor = rf.me
	rf.leaderID = -1
	rf.persist(nil)
	rf.resetElectionTimer()
	term := rf.currentTerm
	args := &RequestVoteArgs{Term: term, CandidateID: rf.me, LastLogIndex: rf.lastIndex(), LastLogTerm: rf.lastTerm()}
	rf.debugf("starting election for term %d", term)

	if rf.n == 1 {
		rf.becomeLeader()
		return
	}
	votes := 1
	for p := 0; p < rf.n; p++ {
		if p == rf.me {
			continue
		}
		go func(p int) {
			ctx, cancel := context.WithTimeout(context.Background(), rf.cfg.RPCTimeout)
			defer cancel()
			reply, err := rf.trans.RequestVote(ctx, p, args)
			if err != nil {
				return
			}
			rf.mu.Lock()
			defer rf.mu.Unlock()
			if reply.Term > rf.currentTerm {
				rf.becomeFollower(reply.Term)
				rf.persist(nil)
				return
			}
			if rf.role != candidate || rf.currentTerm != term || !reply.VoteGranted {
				return
			}
			votes++
			if votes > rf.n/2 {
				rf.becomeLeader()
			}
		}(p)
	}
}

// HandleRequestVote is the RequestVote RPC handler.
func (rf *Raft) HandleRequestVote(args *RequestVoteArgs) *RequestVoteReply {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	reply := &RequestVoteReply{}
	if rf.killed() {
		return reply
	}
	defer rf.persistIfChanged(rf.currentTerm, rf.votedFor, false)
	if args.Term > rf.currentTerm {
		rf.becomeFollower(args.Term)
	}
	reply.Term = rf.currentTerm
	if args.Term < rf.currentTerm {
		return reply
	}
	// Election restriction (5.4.1): only vote for a candidate whose log is at
	// least as up to date as ours, so a new leader holds every committed entry.
	upToDate := args.LastLogTerm > rf.lastTerm() ||
		(args.LastLogTerm == rf.lastTerm() && args.LastLogIndex >= rf.lastIndex())
	if (rf.votedFor == -1 || rf.votedFor == args.CandidateID) && upToDate {
		rf.votedFor = args.CandidateID
		reply.VoteGranted = true
		rf.resetElectionTimer()
	}
	return reply
}

// ---------------------------------------------------------------------------
// Log replication

func (rf *Raft) signalReplicators() {
	for p, c := range rf.replicateC {
		if p == rf.me {
			continue
		}
		select {
		case c <- struct{}{}:
		default: // a send is already pending
		}
	}
}

// replicator owns replication to one follower, so at most one RPC per peer is
// in flight and a slow or dead peer never delays the others.
func (rf *Raft) replicator(p int) {
	for {
		select {
		case <-rf.stopC:
			return
		case <-rf.replicateC[p]:
		}
		// Keep sending while the follower is behind, so a lagging peer
		// catches up in back-to-back batches rather than one per heartbeat.
		for rf.replicateOnce(p) {
			if rf.killed() {
				return
			}
		}
	}
}

// replicateOnce sends one AppendEntries or InstallSnapshot to peer p and
// reports whether more work is immediately available.
func (rf *Raft) replicateOnce(p int) bool {
	rf.mu.Lock()
	if rf.role != leader {
		rf.mu.Unlock()
		return false
	}
	if rf.nextIndex[p] <= rf.snapIndex() {
		return rf.sendSnapshot(p) // releases mu
	}
	term := rf.currentTerm
	prev := rf.nextIndex[p] - 1
	end := rf.lastIndex()
	if max := rf.cfg.MaxEntriesPerAppend; max > 0 && end-prev > max {
		end = prev + max
	}
	entries := make([]LogEntry, end-prev)
	copy(entries, rf.log[prev+1-rf.snapIndex():end+1-rf.snapIndex()])
	args := &AppendEntriesArgs{
		Term: term, LeaderID: rf.me,
		PrevLogIndex: prev, PrevLogTerm: rf.entry(prev).Term,
		Entries: entries, LeaderCommit: rf.commitIndex,
	}
	rf.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), rf.cfg.RPCTimeout)
	reply, err := rf.trans.AppendEntries(ctx, p, args)
	cancel()
	if err != nil {
		return false
	}

	rf.mu.Lock()
	defer rf.mu.Unlock()
	if reply.Term > rf.currentTerm {
		rf.becomeFollower(reply.Term)
		rf.persist(nil)
		return false
	}
	if rf.role != leader || rf.currentTerm != term {
		return false // stale reply from an earlier term
	}
	if reply.Success {
		match := prev + len(entries)
		if match > rf.matchIndex[p] {
			rf.matchIndex[p] = match
		}
		if match+1 > rf.nextIndex[p] {
			rf.nextIndex[p] = match + 1
		}
		rf.advanceCommit()
		return rf.nextIndex[p] <= rf.lastIndex()
	}
	// Fast backup: jump past the whole conflicting term.
	next := reply.ConflictIndex
	if reply.ConflictTerm != -1 {
		for i := rf.lastIndex(); i > rf.snapIndex(); i-- {
			if t := rf.entry(i).Term; t == reply.ConflictTerm {
				next = i + 1
				break
			} else if t < reply.ConflictTerm {
				break
			}
		}
	}
	if next < 1 {
		next = 1
	}
	if next <= rf.matchIndex[p] {
		next = rf.matchIndex[p] + 1 // never back up over known-matching entries
	}
	rf.nextIndex[p] = next
	return true
}

// advanceCommit moves commitIndex to the highest index stored on a majority.
// Only entries from the current term are counted directly (5.4.2, Fig. 8):
// earlier entries become committed indirectly once a current-term entry does.
func (rf *Raft) advanceCommit() {
	for idx := rf.lastIndex(); idx > rf.commitIndex && idx > rf.snapIndex(); idx-- {
		if rf.entry(idx).Term != rf.currentTerm {
			break
		}
		count := 0
		for p := 0; p < rf.n; p++ {
			if rf.matchIndex[p] >= idx {
				count++
			}
		}
		if count > rf.n/2 {
			rf.commitIndex = idx
			rf.applyCond.Broadcast()
			return
		}
	}
}

// HandleAppendEntries is the AppendEntries RPC handler.
func (rf *Raft) HandleAppendEntries(args *AppendEntriesArgs) *AppendEntriesReply {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	reply := &AppendEntriesReply{ConflictTerm: -1}
	if rf.killed() {
		return reply
	}
	logChanged := false
	defer func(term, vote int) { rf.persistIfChanged(term, vote, logChanged) }(rf.currentTerm, rf.votedFor)
	if args.Term < rf.currentTerm {
		reply.Term = rf.currentTerm
		return reply
	}
	rf.becomeFollower(args.Term) // also steps down a candidate of the same term
	rf.leaderID = args.LeaderID
	rf.resetElectionTimer()
	reply.Term = rf.currentTerm

	prev, entries := args.PrevLogIndex, args.Entries
	// Entries at or before our snapshot are committed and already match; skip them.
	if prev < rf.snapIndex() {
		skip := rf.snapIndex() - prev
		if skip >= len(entries) {
			reply.Success = true
			return reply
		}
		entries = entries[skip:]
		prev = rf.snapIndex()
	} else {
		if prev > rf.lastIndex() {
			reply.ConflictIndex = rf.lastIndex() + 1
			return reply
		}
		if t := rf.entry(prev).Term; t != args.PrevLogTerm {
			reply.ConflictTerm = t
			i := prev
			for i > rf.snapIndex()+1 && rf.entry(i-1).Term == t {
				i--
			}
			reply.ConflictIndex = i
			return reply
		}
	}

	// Append new entries, truncating only on a real conflict: an old,
	// reordered RPC must not cut off entries a newer RPC already added.
	for i, e := range entries {
		idx := prev + 1 + i
		if idx <= rf.lastIndex() {
			if rf.entry(idx).Term == e.Term {
				continue
			}
			rf.log = rf.log[:idx-rf.snapIndex()]
		}
		rf.log = append(rf.log, entries[i:]...)
		logChanged = true
		break
	}

	if args.LeaderCommit > rf.commitIndex {
		newCommit := args.LeaderCommit
		if last := prev + len(entries); last < newCommit {
			newCommit = last
		}
		if newCommit > rf.commitIndex {
			rf.commitIndex = newCommit
			rf.applyCond.Broadcast()
		}
	}
	reply.Success = true
	return reply
}

// ---------------------------------------------------------------------------
// Snapshots

// sendSnapshot is called with mu held and releases it.
func (rf *Raft) sendSnapshot(p int) bool {
	term := rf.currentTerm
	args := &InstallSnapshotArgs{
		Term: term, LeaderID: rf.me,
		LastIncludedIndex: rf.snapIndex(), LastIncludedTerm: rf.snapTerm(),
		Data: rf.snapshot,
	}
	rf.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), rf.cfg.RPCTimeout)
	reply, err := rf.trans.InstallSnapshot(ctx, p, args)
	cancel()
	if err != nil {
		return false
	}
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if reply.Term > rf.currentTerm {
		rf.becomeFollower(reply.Term)
		rf.persist(nil)
		return false
	}
	if rf.role != leader || rf.currentTerm != term {
		return false
	}
	if args.LastIncludedIndex > rf.matchIndex[p] {
		rf.matchIndex[p] = args.LastIncludedIndex
	}
	if args.LastIncludedIndex+1 > rf.nextIndex[p] {
		rf.nextIndex[p] = args.LastIncludedIndex + 1
	}
	return rf.nextIndex[p] <= rf.lastIndex()
}

// HandleInstallSnapshot is the InstallSnapshot RPC handler.
func (rf *Raft) HandleInstallSnapshot(args *InstallSnapshotArgs) *InstallSnapshotReply {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	reply := &InstallSnapshotReply{}
	if rf.killed() {
		return reply
	}
	oldTerm, oldVote := rf.currentTerm, rf.votedFor
	if args.Term < rf.currentTerm {
		reply.Term = rf.currentTerm
		return reply
	}
	rf.becomeFollower(args.Term)
	rf.leaderID = args.LeaderID
	rf.resetElectionTimer()
	reply.Term = rf.currentTerm

	if args.LastIncludedIndex <= rf.snapIndex() {
		rf.persistIfChanged(oldTerm, oldVote, false)
		return reply // we already have this much (or more)
	}
	// Keep the entries after the snapshot if our log agrees with it there;
	// otherwise the whole log is superseded.
	sentinel := LogEntry{Index: args.LastIncludedIndex, Term: args.LastIncludedTerm}
	if args.LastIncludedIndex < rf.lastIndex() && rf.entry(args.LastIncludedIndex).Term == args.LastIncludedTerm {
		rf.log = append([]LogEntry{sentinel}, rf.log[args.LastIncludedIndex-rf.snapIndex()+1:]...)
	} else {
		rf.log = []LogEntry{sentinel}
	}
	rf.snapshot = args.Data
	if args.LastIncludedIndex > rf.commitIndex {
		rf.commitIndex = args.LastIncludedIndex
	}
	rf.persist(args.Data)
	rf.pendingSnap = &ApplyMsg{
		SnapshotValid: true, Snapshot: args.Data,
		SnapshotIndex: args.LastIncludedIndex, SnapshotTerm: args.LastIncludedTerm,
	}
	rf.applyCond.Broadcast()
	rf.debugf("installed snapshot through %d from leader %d", args.LastIncludedIndex, args.LeaderID)
	return reply
}

func (rf *Raft) debugf(format string, a ...any) {
	if rf.cfg.Logger != nil {
		rf.cfg.Logger.Printf("[peer %d term %d %s] %s", rf.me, rf.currentTerm, rf.role, fmt.Sprintf(format, a...))
	}
}

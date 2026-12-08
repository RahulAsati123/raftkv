package raft

import (
	"context"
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

	// Durability. Every change to term, vote or log is queued as a WAL Record
	// while mu is held, so queue order is mutation order. The writer goroutine
	// appends everything queued with one fsync (group commit). RPC handlers
	// wait for their records before replying. The leader does not wait in
	// Start: it counts its own copy toward a majority once the record is
	// durable (Raft paper, section 10.2.1).
	qMu            sync.Mutex
	qCond          *sync.Cond // broadcast (with qMu held) when durable advances
	queue          []Record
	enqueued       uint64 // version of the newest queued record
	durable        uint64 // version of the newest record on disk
	writeC         chan struct{}
	durableC       chan struct{}
	pendingAppends []pendingAppend // leader entries waiting to be durable (guarded by mu)
}

type pendingAppend struct {
	version     uint64
	index, term int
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
		writeC:     make(chan struct{}, 1),
		durableC:   make(chan struct{}, 1),
	}
	rf.applyCond = sync.NewCond(&rf.mu)
	rf.qCond = sync.NewCond(&rf.qMu)
	if err := rf.restore(); err != nil {
		return nil, err
	}
	rf.resetElectionTimer()

	go rf.ticker()
	go rf.applier()
	go rf.writer()
	go rf.durableNotifier()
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
	// Followers may receive the entry before it is on our disk; we count
	// ourselves toward a majority only once the writer has made it durable.
	v := rf.enqueue(Record{Kind: RecordEntries, Entries: []LogEntry{rf.log[len(rf.log)-1]}})
	rf.pendingAppends = append(rf.pendingAppends, pendingAppend{v, index, rf.currentTerm})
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
	if index <= rf.snapIndex() || index > rf.commitIndex {
		rf.mu.Unlock()
		return
	}
	term := rf.entry(index).Term
	rf.mu.Unlock()

	// Write the (possibly large) snapshot file without holding mu.
	if err := rf.storage.SaveSnapshot(index, term, snapshot); err != nil {
		panic(fmt.Sprintf("raft: save snapshot: %v", err))
	}

	rf.mu.Lock()
	defer rf.mu.Unlock()
	// An InstallSnapshot may have moved things on while mu was released.
	if index <= rf.snapIndex() || index > rf.lastIndex() || rf.entry(index).Term != term {
		return
	}
	rf.log = append([]LogEntry{{Index: index, Term: term}}, rf.log[index-rf.snapIndex()+1:]...)
	rf.snapshot = snapshot
	rf.enqueue(Record{Kind: RecordSnapshot, SnapIndex: index, SnapTerm: term})
	rf.debugf("snapshot through index %d (term %d)", index, term)
}

// PersistedSize is the size of the durable Raft state; the service compares
// it against its limit to decide when to snapshot.
func (rf *Raft) PersistedSize() int { return rf.storage.Size() }

// Kill stops the peer's goroutines. Further RPCs are rejected.
func (rf *Raft) Kill() {
	if atomic.CompareAndSwapInt32(&rf.dead, 0, 1) {
		close(rf.stopC)
		rf.mu.Lock()
		rf.applyCond.Broadcast()
		rf.mu.Unlock()
		rf.qMu.Lock()
		rf.qCond.Broadcast()
		rf.qMu.Unlock()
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

// enqueue queues records for the writer (caller holds mu) and returns the
// version to pass to waitDurable.
func (rf *Raft) enqueue(recs ...Record) uint64 {
	rf.qMu.Lock()
	rf.queue = append(rf.queue, recs...)
	rf.enqueued++
	v := rf.enqueued
	rf.qMu.Unlock()
	select {
	case rf.writeC <- struct{}{}:
	default:
	}
	return v
}

func (rf *Raft) hardState() Record {
	return Record{Kind: RecordHardState, HardState: HardState{Term: rf.currentTerm, VotedFor: rf.votedFor}}
}

// waitDurable blocks until version v is on disk. Callers hold mu: they must
// not reply or act before the change is durable (a vote, or entries the
// leader will count as replicated). The writer never takes mu, so this
// cannot deadlock.
func (rf *Raft) waitDurable(v uint64) {
	rf.qMu.Lock()
	defer rf.qMu.Unlock()
	for rf.durable < v && !rf.killed() {
		rf.qCond.Wait()
	}
}

// saveBeforeReply makes term/vote changes and log entries from fromIndex
// onward (if fromIndex > 0) durable. RPC handlers call it before replying.
func (rf *Raft) saveBeforeReply(oldTerm, oldVote, fromIndex int) {
	var recs []Record
	if oldTerm != rf.currentTerm || oldVote != rf.votedFor {
		recs = append(recs, rf.hardState())
	}
	if fromIndex > 0 && fromIndex <= rf.lastIndex() {
		es := make([]LogEntry, rf.lastIndex()-fromIndex+1)
		copy(es, rf.log[fromIndex-rf.snapIndex():])
		recs = append(recs, Record{Kind: RecordEntries, Entries: es})
	}
	if len(recs) > 0 {
		rf.waitDurable(rf.enqueue(recs...))
	}
}

// writer is the only goroutine that writes the log. Everything queued since
// its last write goes out in one storage call (one fsync).
func (rf *Raft) writer() {
	for {
		select {
		case <-rf.stopC:
			return
		case <-rf.writeC:
		}
		rf.qMu.Lock()
		batch, top := rf.queue, rf.enqueued
		rf.queue = nil
		rf.qMu.Unlock()
		if len(batch) == 0 {
			continue
		}
		if err := rf.storage.Write(batch); err != nil {
			// Continuing after a failed write could break safety (e.g. voting
			// twice in one term), so stop the process.
			panic(fmt.Sprintf("raft: write to storage: %v", err))
		}
		rf.qMu.Lock()
		rf.durable = top
		rf.qCond.Broadcast()
		rf.qMu.Unlock()
		select {
		case rf.durableC <- struct{}{}:
		default:
		}
	}
}

// durableNotifier lets the leader count its own copy of entries that are now
// on disk. It is separate from writer because it needs mu, which a handler
// waiting in waitDurable may be holding.
func (rf *Raft) durableNotifier() {
	for {
		select {
		case <-rf.stopC:
			return
		case <-rf.durableC:
		}
		rf.qMu.Lock()
		v := rf.durable
		rf.qMu.Unlock()

		rf.mu.Lock()
		n := 0
		for _, p := range rf.pendingAppends {
			if p.version > v {
				break
			}
			if rf.role == leader && rf.currentTerm == p.term && p.index > rf.matchIndex[rf.me] {
				rf.matchIndex[rf.me] = p.index
			}
			n++
		}
		rf.pendingAppends = rf.pendingAppends[n:]
		if n > 0 && rf.role == leader {
			rf.advanceCommit()
		}
		rf.mu.Unlock()
	}
}

func (rf *Raft) restore() error {
	st, err := rf.storage.Load()
	if err != nil {
		return err
	}
	rf.currentTerm, rf.votedFor = st.HardState.Term, st.HardState.VotedFor
	rf.log = append([]LogEntry{{Index: st.SnapIndex, Term: st.SnapTerm}}, st.Entries...)
	rf.snapshot = st.Snapshot
	if st.SnapIndex > 0 {
		// The service restarts empty; hand it the snapshot first.
		rf.pendingSnap = &ApplyMsg{
			SnapshotValid: true, Snapshot: rf.snapshot,
			SnapshotIndex: st.SnapIndex, SnapshotTerm: st.SnapTerm,
		}
		rf.commitIndex = st.SnapIndex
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
	rf.role = leader
	rf.leaderID = rf.me
	for p := range rf.nextIndex {
		rf.nextIndex[p] = rf.lastIndex() + 1
		rf.matchIndex[p] = 0
	}
	// Our own entries count toward a majority only once known durable; only
	// current-term entries are counted directly anyway (see advanceCommit).
	rf.matchIndex[rf.me] = 0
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
	rf.waitDurable(rf.enqueue(rf.hardState())) // never vote twice in one term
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
				rf.enqueue(rf.hardState())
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
	defer rf.saveBeforeReply(rf.currentTerm, rf.votedFor, 0)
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
		rf.enqueue(rf.hardState())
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
	fromIndex := 0 // first log index changed, if any
	defer func(term, vote int) { rf.saveBeforeReply(term, vote, fromIndex) }(rf.currentTerm, rf.votedFor)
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
		fromIndex = idx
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
		rf.enqueue(rf.hardState())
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
		rf.saveBeforeReply(oldTerm, oldVote, 0)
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
	if err := rf.storage.SaveSnapshot(args.LastIncludedIndex, args.LastIncludedTerm, args.Data); err != nil {
		panic(fmt.Sprintf("raft: save snapshot: %v", err))
	}
	var recs []Record // in mutation order: the term changed first
	if oldTerm != rf.currentTerm || oldVote != rf.votedFor {
		recs = append(recs, rf.hardState())
	}
	recs = append(recs, Record{Kind: RecordSnapshot, SnapIndex: args.LastIncludedIndex, SnapTerm: args.LastIncludedTerm})
	rf.waitDurable(rf.enqueue(recs...))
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

// Status is a point-in-time view of a peer, for dashboards and demos.
type Status struct {
	ID          int
	Term        int
	Role        string
	LeaderHint  int
	LastIndex   int
	CommitIndex int
	LastApplied int
	SnapIndex   int
}

func (rf *Raft) Status() Status {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	hint := rf.leaderID
	if rf.role == leader {
		hint = rf.me
	}
	return Status{
		ID: rf.me, Term: rf.currentTerm, Role: rf.role.String(), LeaderHint: hint,
		LastIndex: rf.lastIndex(), CommitIndex: rf.commitIndex,
		LastApplied: rf.lastApplied, SnapIndex: rf.snapIndex(),
	}
}

// LogTail returns a copy of the last n log entries (fewer if the log after
// the snapshot is shorter).
func (rf *Raft) LogTail(n int) []LogEntry {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	start := len(rf.log) - n
	if start < 1 {
		start = 1
	}
	return append([]LogEntry(nil), rf.log[start:]...)
}

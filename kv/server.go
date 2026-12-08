package kv

import (
	"bytes"
	"encoding/gob"
	"log"
	"sync"
	"sync/atomic"
	"time"

	"github.com/RahulAsati123/raftkv/raft"
)

// requestTimeout bounds how long a server waits for its proposal to commit
// before telling the client to try elsewhere (e.g. it is a partitioned leader).
const requestTimeout = 800 * time.Millisecond

// result is what the apply loop hands to the RPC handler waiting on an index.
type result struct {
	clientID int64
	seq      int64
	err      Err
	value    string
}

type Server struct {
	mu      sync.Mutex
	me      int
	rf      *raft.Raft
	applyCh chan raft.ApplyMsg
	dead    int32
	stopC   chan struct{}

	// maxRaftState: snapshot when Raft's persisted state grows past this many
	// bytes. -1 disables snapshots.
	maxRaftState int

	data        map[string]string
	lastSeq     map[int64]int64 // highest write Seq applied per client (duplicate detection)
	lastApplied int
	waiters     map[int]chan result // log index -> handler waiting for it

	// owns reports whether this replica group is responsible for a key
	// (nil = all keys). Set once at startup from the static shard map.
	owns func(key string) bool

	// Stats
	applied atomic.Int64
}

// snapshotState is what goes into a snapshot.
type snapshotState struct {
	Data    map[string]string
	LastSeq map[int64]int64
}

// NewServer wires a KV server to a Raft peer. applyCh must be the channel
// that peer delivers committed entries on.
func NewServer(me int, rf *raft.Raft, applyCh chan raft.ApplyMsg, maxRaftState int) *Server {
	s := &Server{
		me:           me,
		rf:           rf,
		applyCh:      applyCh,
		maxRaftState: maxRaftState,
		data:         map[string]string{},
		lastSeq:      map[int64]int64{},
		waiters:      map[int]chan result{},
		stopC:        make(chan struct{}),
	}
	go s.applyLoop()
	return s
}

func (s *Server) Raft() *raft.Raft { return s.rf }

// SetKeyFilter restricts this group to the keys for which owns returns true.
// Call before serving requests.
func (s *Server) SetKeyFilter(owns func(key string) bool) { s.owns = owns }

// Get handles a client read. It goes through the log like a write, so the
// value returned is never stale (a deposed leader cannot answer reads).
func (s *Server) Get(args *GetArgs) *GetReply {
	if s.owns != nil && !s.owns(args.Key) {
		return &GetReply{Err: ErrWrongGroup, LeaderHint: -1}
	}
	err, value := s.submit(op{Kind: opGet, Key: args.Key, ClientID: args.ClientID, Seq: args.Seq})
	return &GetReply{Err: err, Value: value, LeaderHint: s.rf.LeaderHint()}
}

func (s *Server) PutAppend(args *PutAppendArgs) *PutAppendReply {
	if s.owns != nil && !s.owns(args.Key) {
		return &PutAppendReply{Err: ErrWrongGroup, LeaderHint: -1}
	}
	kind := opPut
	if args.Append {
		kind = opAppend
	}
	err, _ := s.submit(op{Kind: kind, Key: args.Key, Value: args.Value, ClientID: args.ClientID, Seq: args.Seq})
	return &PutAppendReply{Err: err, LeaderHint: s.rf.LeaderHint()}
}

// submit proposes o to Raft and waits until it is applied at the index Raft
// assigned. If a different command shows up at that index, or the term moves
// on, leadership was lost and the client must retry elsewhere.
func (s *Server) submit(o op) (Err, string) {
	if s.killed() {
		return ErrWrongLeader, ""
	}
	index, term, isLeader := s.rf.Start(o.encode())
	if !isLeader {
		return ErrWrongLeader, ""
	}
	ch := make(chan result, 1)
	s.mu.Lock()
	s.waiters[index] = ch
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		if s.waiters[index] == ch {
			delete(s.waiters, index)
		}
		s.mu.Unlock()
	}()

	timeout := time.NewTimer(requestTimeout)
	defer timeout.Stop()
	check := time.NewTicker(20 * time.Millisecond)
	defer check.Stop()
	for {
		select {
		case r := <-ch:
			if r.clientID != o.ClientID || r.seq != o.Seq {
				return ErrWrongLeader, "" // our entry was overwritten
			}
			return r.err, r.value
		case <-check.C:
			if t, _ := s.rf.State(); t != term {
				return ErrWrongLeader, ""
			}
		case <-timeout.C:
			return ErrTimeout, ""
		}
	}
}

// applyLoop applies committed commands to the state machine in log order.
func (s *Server) applyLoop() {
	for {
		var m raft.ApplyMsg
		select {
		case m = <-s.applyCh:
		case <-s.stopC:
			return
		}
		s.mu.Lock()
		switch {
		case m.SnapshotValid:
			if m.SnapshotIndex > s.lastApplied {
				s.restore(m.Snapshot)
				s.lastApplied = m.SnapshotIndex
			}
		case m.CommandValid:
			if m.CommandIndex <= s.lastApplied {
				break
			}
			s.lastApplied = m.CommandIndex
			o, err := decodeOp(m.Command)
			if err != nil {
				log.Printf("kv server %d: skipping index %d: %v", s.me, m.CommandIndex, err)
				break
			}
			r := s.apply(o)
			s.applied.Add(1)
			if ch, ok := s.waiters[m.CommandIndex]; ok {
				ch <- r
				delete(s.waiters, m.CommandIndex)
			}
			if s.maxRaftState > 0 && s.rf.PersistedSize() >= s.maxRaftState*9/10 {
				snap := s.encodeSnapshot()
				idx := m.CommandIndex
				s.mu.Unlock()
				s.rf.Snapshot(idx, snap)
				continue
			}
		}
		s.mu.Unlock()
	}
}

// apply executes one op (caller holds mu). Writes are deduplicated by
// (ClientID, Seq): a client retries until it hears OK, so the same write can
// be committed more than once, but must take effect only once.
func (s *Server) apply(o op) result {
	r := result{clientID: o.ClientID, seq: o.Seq, err: OK}
	switch o.Kind {
	case opGet:
		v, ok := s.data[o.Key]
		if !ok {
			r.err = ErrNoKey
		}
		r.value = v
	case opPut, opAppend:
		if o.Seq <= s.lastSeq[o.ClientID] {
			return r // duplicate
		}
		s.lastSeq[o.ClientID] = o.Seq
		if o.Kind == opPut {
			s.data[o.Key] = o.Value
		} else {
			s.data[o.Key] += o.Value
		}
	}
	return r
}

func (s *Server) encodeSnapshot() []byte {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(snapshotState{s.data, s.lastSeq}); err != nil {
		panic(err)
	}
	return buf.Bytes()
}

func (s *Server) restore(b []byte) {
	if len(b) == 0 {
		return
	}
	var st snapshotState
	if err := gob.NewDecoder(bytes.NewReader(b)).Decode(&st); err != nil {
		panic(err)
	}
	s.data, s.lastSeq = st.Data, st.LastSeq
	if s.data == nil {
		s.data = map[string]string{}
	}
	if s.lastSeq == nil {
		s.lastSeq = map[int64]int64{}
	}
}

// AppliedOps is the number of commands this replica has applied.
func (s *Server) AppliedOps() int64 { return s.applied.Load() }

func (s *Server) Kill() {
	if atomic.CompareAndSwapInt32(&s.dead, 0, 1) {
		s.rf.Kill()
		close(s.stopC)
	}
}

func (s *Server) killed() bool { return atomic.LoadInt32(&s.dead) == 1 }

// Data returns a copy of this replica's key-value map.
func (s *Server) Data() map[string]string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[string]string, len(s.data))
	for k, v := range s.data {
		out[k] = v
	}
	return out
}

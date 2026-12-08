package kv

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"sync"
	"time"
)

// Clerk is a client of one replica group. It retries each operation, across
// servers, until it succeeds, so callers see only successful results. A
// Clerk runs one operation at a time; use several Clerks for concurrency.
type Clerk struct {
	mu       sync.Mutex
	conn     Conn
	n        int
	clientID int64
	seq      int64
	leader   int // server we believe is leader

	RPCTimeout time.Duration
}

func NewClerk(conn Conn, nServers int) *Clerk {
	return &Clerk{conn: conn, n: nServers, clientID: randomID(), RPCTimeout: time.Second}
}

func randomID() int64 {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(err)
	}
	return int64(binary.BigEndian.Uint64(b[:]) >> 1)
}

// Get returns the current value for key, or "" if it does not exist.
func (ck *Clerk) Get(key string) string {
	ck.mu.Lock()
	defer ck.mu.Unlock()
	ck.seq++
	args := &GetArgs{Key: key, ClientID: ck.clientID, Seq: ck.seq}
	failed := make([]bool, ck.n)
	for {
		ctx, cancel := context.WithTimeout(context.Background(), ck.RPCTimeout)
		reply, err := ck.conn.Get(ctx, ck.leader, args)
		cancel()
		if err == nil && (reply.Err == OK || reply.Err == ErrNoKey) {
			return reply.Value
		}
		hint := -1
		if err == nil {
			hint = reply.LeaderHint
		}
		ck.next(failed, hint)
	}
}

func (ck *Clerk) Put(key, value string)    { ck.putAppend(key, value, false) }
func (ck *Clerk) Append(key, value string) { ck.putAppend(key, value, true) }

func (ck *Clerk) putAppend(key, value string, isAppend bool) {
	ck.mu.Lock()
	defer ck.mu.Unlock()
	ck.seq++
	args := &PutAppendArgs{Key: key, Value: value, Append: isAppend, ClientID: ck.clientID, Seq: ck.seq}
	failed := make([]bool, ck.n)
	for {
		ctx, cancel := context.WithTimeout(context.Background(), ck.RPCTimeout)
		reply, err := ck.conn.PutAppend(ctx, ck.leader, args)
		cancel()
		if err == nil && reply.Err == OK {
			return
		}
		hint := -1
		if err == nil {
			hint = reply.LeaderHint
		}
		ck.next(failed, hint)
	}
}

// next picks the server to try after ck.leader failed. It follows the leader
// hint only if that server has not already failed during this request: a
// leader cut off in a minority still believes it leads, and its followers
// keep pointing at it, so trusting hints blindly can loop forever between
// the two. Once every server has failed, it backs off briefly (an election is
// probably in progress) and starts a new round.
func (ck *Clerk) next(failed []bool, hint int) {
	failed[ck.leader] = true
	if hint >= 0 && hint < ck.n && !failed[hint] {
		ck.leader = hint
		return
	}
	for k := 1; k <= ck.n; k++ {
		if c := (ck.leader + k) % ck.n; !failed[c] {
			ck.leader = c
			return
		}
	}
	for i := range failed {
		failed[i] = false
	}
	ck.leader = (ck.leader + 1) % ck.n
	time.Sleep(50 * time.Millisecond)
}

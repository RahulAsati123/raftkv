package raft_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/gob"
	"errors"
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/RahulAsati123/raftkv/internal/simnet"
	"github.com/RahulAsati123/raftkv/raft"
)

// electionTimeout bounds how long a healthy cluster may go without a leader.
const electionTimeout = 1 * time.Second

func name(i int) string { return fmt.Sprintf("s%d", i) }

// transport adapts simnet to raft.Transport for one peer instance.
type transport struct {
	net  *simnet.Network
	me   int
	dead atomic.Bool
}

var errDead = errors.New("peer is dead")

func (t *transport) RequestVote(ctx context.Context, p int, a *raft.RequestVoteArgs) (*raft.RequestVoteReply, error) {
	if t.dead.Load() {
		return nil, errDead
	}
	r := &raft.RequestVoteReply{}
	return r, t.net.Call(ctx, name(t.me), name(p), "Raft.RequestVote", a, r)
}

func (t *transport) AppendEntries(ctx context.Context, p int, a *raft.AppendEntriesArgs) (*raft.AppendEntriesReply, error) {
	if t.dead.Load() {
		return nil, errDead
	}
	r := &raft.AppendEntriesReply{}
	return r, t.net.Call(ctx, name(t.me), name(p), "Raft.AppendEntries", a, r)
}

func (t *transport) InstallSnapshot(ctx context.Context, p int, a *raft.InstallSnapshotArgs) (*raft.InstallSnapshotReply, error) {
	if t.dead.Load() {
		return nil, errDead
	}
	r := &raft.InstallSnapshotReply{}
	return r, t.net.Call(ctx, name(t.me), name(p), "Raft.InstallSnapshot", a, r)
}

func encodeCmd(v int) []byte {
	b := make([]byte, 8)
	binary.BigEndian.PutUint64(b, uint64(v))
	return b
}

func decodeCmd(b []byte) int { return int(binary.BigEndian.Uint64(b)) }

// testSnapshot is what the test "service" stores in a snapshot: every command
// it has applied, so a restored peer can still be checked for consistency.
type testSnapshot struct {
	LastIndex int
	Cmds      map[int]int
}

const snapshotEvery = 10

type cluster struct {
	t        *testing.T
	n        int
	net      *simnet.Network
	snapshot bool // service snapshots every snapshotEvery entries

	mu         sync.Mutex
	rafts      []*raft.Raft
	storages   []*raft.MemoryStorage
	transports []*transport
	stops      []chan struct{}
	connected  []bool
	logs       []map[int]int // per peer: index -> applied command
	applyErr   string
	maxIndex   int

	start    time.Time
	rpcs0    int64
	maxIdx0  int
	finished bool
}

func newCluster(t *testing.T, n int, reliable, snapshot bool) *cluster {
	c := &cluster{
		t: t, n: n, net: simnet.New(), snapshot: snapshot,
		rafts:      make([]*raft.Raft, n),
		storages:   make([]*raft.MemoryStorage, n),
		transports: make([]*transport, n),
		stops:      make([]chan struct{}, n),
		connected:  make([]bool, n),
		logs:       make([]map[int]int, n),
		start:      time.Now(),
	}
	c.net.SetReliable(reliable)
	for i := 0; i < n; i++ {
		c.logs[i] = map[int]int{}
		c.storages[i] = raft.NewMemoryStorage()
		c.startPeer(i)
		c.connect(i)
	}
	t.Cleanup(c.cleanup)
	return c
}

func (c *cluster) cleanup() {
	for i := range c.rafts {
		c.crash(i)
	}
	if c.applyErr != "" {
		c.t.Fatal(c.applyErr)
	}
}

func (c *cluster) begin(desc string) {
	c.t.Helper()
	c.t.Logf("%s ...", desc)
	c.start = time.Now()
	c.rpcs0 = c.net.RPCCount()
	c.mu.Lock()
	c.maxIdx0 = c.maxIndex
	c.mu.Unlock()
}

func (c *cluster) end() {
	c.t.Helper()
	c.checkApplyErr()
	c.mu.Lock()
	cmds := c.maxIndex - c.maxIdx0
	c.mu.Unlock()
	c.t.Logf("  ... passed: %.1fs, %d peers, %d RPCs, %d commands",
		time.Since(c.start).Seconds(), c.n, c.net.RPCCount()-c.rpcs0, cmds)
}

func (c *cluster) checkApplyErr() {
	c.t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.applyErr != "" {
		c.t.Fatal(c.applyErr)
	}
}

// crash kills peer i. Its storage is copied, so the dead instance can no
// longer change what a restarted instance will read.
func (c *cluster) crash(i int) {
	c.disconnect(i)
	c.net.RemoveServer(name(i))
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.rafts[i] != nil {
		c.transports[i].dead.Store(true)
		c.rafts[i].Kill()
		close(c.stops[i])
		c.rafts[i] = nil
	}
	c.storages[i] = c.storages[i].Clone()
}

// startPeer (re)starts peer i from its saved storage.
func (c *cluster) startPeer(i int) {
	c.crash(i)
	c.mu.Lock()
	applyCh := make(chan raft.ApplyMsg)
	stop := make(chan struct{})
	tr := &transport{net: c.net, me: i}
	cfg := raft.DefaultConfig()
	rf, err := raft.New(i, c.n, tr, c.storages[i], applyCh, cfg)
	if err != nil {
		c.mu.Unlock()
		c.t.Fatalf("start peer %d: %v", i, err)
	}
	c.rafts[i], c.transports[i], c.stops[i] = rf, tr, stop
	c.mu.Unlock()

	go c.applier(i, rf, applyCh, stop)
	c.net.AddServer(name(i), map[string]simnet.Handler{
		"Raft.RequestVote":     simnet.Handle(rf.HandleRequestVote),
		"Raft.AppendEntries":   simnet.Handle(rf.HandleAppendEntries),
		"Raft.InstallSnapshot": simnet.Handle(rf.HandleInstallSnapshot),
	})
}

// applier plays the role of the service: it consumes committed entries,
// checks them against every other peer, and snapshots periodically.
func (c *cluster) applier(i int, rf *raft.Raft, applyCh chan raft.ApplyMsg, stop chan struct{}) {
	lastApplied := 0
	for {
		var m raft.ApplyMsg
		select {
		case <-stop:
			return
		case m = <-applyCh:
		}
		c.mu.Lock()
		switch {
		case m.SnapshotValid:
			var s testSnapshot
			if err := gob.NewDecoder(bytes.NewReader(m.Snapshot)).Decode(&s); err != nil {
				c.fail("peer %d: bad snapshot: %v", i, err)
			}
			if s.LastIndex != m.SnapshotIndex {
				c.fail("peer %d: snapshot index %d, contents end at %d", i, m.SnapshotIndex, s.LastIndex)
			}
			for idx, v := range s.Cmds {
				c.record(i, idx, v)
			}
			lastApplied = m.SnapshotIndex
		case m.CommandValid:
			if m.CommandIndex != lastApplied+1 {
				c.fail("peer %d applied index %d out of order (expected %d)", i, m.CommandIndex, lastApplied+1)
			}
			lastApplied = m.CommandIndex
			c.record(i, m.CommandIndex, decodeCmd(m.Command))
			if c.snapshot && m.CommandIndex%snapshotEvery == 0 {
				s := testSnapshot{LastIndex: m.CommandIndex, Cmds: map[int]int{}}
				for idx := 1; idx <= m.CommandIndex; idx++ {
					if v, ok := c.logs[i][idx]; ok {
						s.Cmds[idx] = v
					}
				}
				var buf bytes.Buffer
				gob.NewEncoder(&buf).Encode(s)
				c.mu.Unlock()
				rf.Snapshot(m.CommandIndex, buf.Bytes())
				continue
			}
		}
		c.mu.Unlock()
	}
}

// record stores an applied command and checks the core safety property:
// no two peers ever apply different commands at the same index.
func (c *cluster) record(i, index, v int) {
	for j, l := range c.logs {
		if old, ok := l[index]; ok && old != v {
			c.fail("SAFETY VIOLATION at index %d: peer %d applied %d, peer %d applied %d", index, i, v, j, old)
		}
	}
	c.logs[i][index] = v
	if index > c.maxIndex {
		c.maxIndex = index
	}
}

func (c *cluster) fail(format string, a ...any) {
	if c.applyErr == "" {
		c.applyErr = fmt.Sprintf(format, a...)
	}
}

func (c *cluster) connect(i int) {
	c.mu.Lock()
	c.connected[i] = true
	c.mu.Unlock()
	c.net.Connect(name(i), true)
}

func (c *cluster) disconnect(i int) {
	c.mu.Lock()
	c.connected[i] = false
	c.mu.Unlock()
	c.net.Connect(name(i), false)
}

func (c *cluster) peer(i int) *raft.Raft {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.rafts[i]
}

func (c *cluster) isConnected(i int) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.connected[i]
}

// checkOneLeader waits for exactly one leader among connected peers and
// returns it. It fails if two peers lead in the same term.
func (c *cluster) checkOneLeader() int {
	c.t.Helper()
	for iter := 0; iter < 10; iter++ {
		time.Sleep(time.Duration(450+rand.Intn(100)) * time.Millisecond)
		leaders := map[int][]int{}
		for i := 0; i < c.n; i++ {
			if rf := c.peer(i); rf != nil && c.isConnected(i) {
				if term, ok := rf.State(); ok {
					leaders[term] = append(leaders[term], i)
				}
			}
		}
		last := -1
		for term, ls := range leaders {
			if len(ls) > 1 {
				c.t.Fatalf("term %d has %d leaders: %v", term, len(ls), ls)
			}
			if term > last {
				last = term
			}
		}
		if last != -1 {
			return leaders[last][0]
		}
	}
	c.t.Fatal("expected one leader, got none")
	return -1
}

// checkTerms checks that connected peers agree on the term.
func (c *cluster) checkTerms() int {
	c.t.Helper()
	term := -1
	for i := 0; i < c.n; i++ {
		if rf := c.peer(i); rf != nil && c.isConnected(i) {
			t, _ := rf.State()
			if term == -1 {
				term = t
			} else if term != t {
				c.t.Fatal("peers disagree on term")
			}
		}
	}
	return term
}

func (c *cluster) checkNoLeader() {
	c.t.Helper()
	for i := 0; i < c.n; i++ {
		if rf := c.peer(i); rf != nil && c.isConnected(i) {
			if _, ok := rf.State(); ok {
				c.t.Fatalf("expected no leader among connected peers, but %d claims to be one", i)
			}
		}
	}
}

// nCommitted reports how many peers have applied index, and the command.
func (c *cluster) nCommitted(index int) (int, int) {
	c.t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.applyErr != "" {
		c.t.Fatal(c.applyErr)
	}
	count, cmd := 0, -1
	for i := range c.logs {
		if v, ok := c.logs[i][index]; ok {
			if count > 0 && v != cmd {
				c.t.Fatalf("committed values do not match at index %d: %d vs %d", index, cmd, v)
			}
			count++
			cmd = v
		}
	}
	return count, cmd
}

// wait waits for at least n peers to apply index. It gives up (returns -1)
// if startTerm is set and some peer moves past it, since the entry may then
// never commit.
func (c *cluster) wait(index, n, startTerm int) int {
	c.t.Helper()
	to := 10 * time.Millisecond
	for iter := 0; iter < 30; iter++ {
		if nd, _ := c.nCommitted(index); nd >= n {
			break
		}
		time.Sleep(to)
		if to < time.Second {
			to *= 2
		}
		if startTerm > -1 {
			for i := 0; i < c.n; i++ {
				if rf := c.peer(i); rf != nil {
					if t, _ := rf.State(); t > startTerm {
						return -1
					}
				}
			}
		}
	}
	nd, cmd := c.nCommitted(index)
	if nd < n {
		c.t.Fatalf("only %d peers applied index %d, wanted %d", nd, index, n)
	}
	return cmd
}

// one submits cmd, waits until expected peers apply it, and returns its
// index. With retry, it resubmits if a leader fails before committing.
func (c *cluster) one(cmd, expected int, retry bool) int {
	c.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	start := 0
	for time.Now().Before(deadline) {
		index := -1
		for k := 0; k < c.n; k++ {
			start = (start + 1) % c.n
			if rf := c.peer(start); rf != nil && c.isConnected(start) {
				if i, _, ok := rf.Start(encodeCmd(cmd)); ok {
					index = i
					break
				}
			}
		}
		if index != -1 {
			t1 := time.Now()
			for time.Since(t1) < 2*time.Second {
				if nd, v := c.nCommitted(index); nd > 0 && nd >= expected && v == cmd {
					return index
				}
				time.Sleep(20 * time.Millisecond)
			}
			if !retry {
				c.t.Fatalf("one(%d) failed to reach agreement", cmd)
			}
		} else {
			time.Sleep(50 * time.Millisecond)
		}
	}
	c.checkApplyErr()
	c.t.Fatalf("one(%d) failed to reach agreement", cmd)
	return -1
}

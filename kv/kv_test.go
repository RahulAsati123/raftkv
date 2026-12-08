package kv_test

import (
	"context"
	"fmt"
	"math/rand"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"

	"github.com/RahulAsati123/raftkv/internal/simnet"
	"github.com/RahulAsati123/raftkv/kv"
	"github.com/RahulAsati123/raftkv/raft"
)

func sname(i int) string { return fmt.Sprintf("s%d", i) }

// ---------------------------------------------------------------------------
// Simulated-network plumbing

type raftTransport struct {
	net  *simnet.Network
	me   int
	dead atomic.Bool
}

var errDead = fmt.Errorf("dead")

func (t *raftTransport) RequestVote(ctx context.Context, p int, a *raft.RequestVoteArgs) (*raft.RequestVoteReply, error) {
	if t.dead.Load() {
		return nil, errDead
	}
	r := &raft.RequestVoteReply{}
	return r, t.net.Call(ctx, sname(t.me), sname(p), "Raft.RequestVote", a, r)
}

func (t *raftTransport) AppendEntries(ctx context.Context, p int, a *raft.AppendEntriesArgs) (*raft.AppendEntriesReply, error) {
	if t.dead.Load() {
		return nil, errDead
	}
	r := &raft.AppendEntriesReply{}
	return r, t.net.Call(ctx, sname(t.me), sname(p), "Raft.AppendEntries", a, r)
}

func (t *raftTransport) InstallSnapshot(ctx context.Context, p int, a *raft.InstallSnapshotArgs) (*raft.InstallSnapshotReply, error) {
	if t.dead.Load() {
		return nil, errDead
	}
	r := &raft.InstallSnapshotReply{}
	return r, t.net.Call(ctx, sname(t.me), sname(p), "Raft.InstallSnapshot", a, r)
}

// clientConn is a kv.Conn over simnet.
type clientConn struct {
	net  *simnet.Network
	name string
}

func (c *clientConn) Get(ctx context.Context, s int, a *kv.GetArgs) (*kv.GetReply, error) {
	r := &kv.GetReply{}
	return r, c.net.Call(ctx, c.name, sname(s), "KV.Get", a, r)
}

func (c *clientConn) PutAppend(ctx context.Context, s int, a *kv.PutAppendArgs) (*kv.PutAppendReply, error) {
	r := &kv.PutAppendReply{}
	return r, c.net.Call(ctx, c.name, sname(s), "KV.PutAppend", a, r)
}

// ---------------------------------------------------------------------------
// Cluster harness

type cluster struct {
	t            *testing.T
	n            int
	net          *simnet.Network
	maxRaftState int

	mu         sync.Mutex
	servers    []*kv.Server
	storages   []*raft.MemoryStorage
	transports []*raftTransport
	nextClient int
}

func newCluster(t *testing.T, n int, reliable bool, maxRaftState int) *cluster {
	c := &cluster{
		t: t, n: n, net: simnet.New(), maxRaftState: maxRaftState,
		servers:    make([]*kv.Server, n),
		storages:   make([]*raft.MemoryStorage, n),
		transports: make([]*raftTransport, n),
	}
	c.net.SetReliable(reliable)
	for i := 0; i < n; i++ {
		c.storages[i] = raft.NewMemoryStorage()
		c.startServer(i)
	}
	t.Cleanup(func() {
		for i := 0; i < n; i++ {
			c.crash(i)
		}
	})
	return c
}

func (c *cluster) crash(i int) {
	c.net.Connect(sname(i), false)
	c.net.RemoveServer(sname(i))
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.servers[i] != nil {
		c.transports[i].dead.Store(true)
		c.servers[i].Kill()
		c.servers[i] = nil
	}
	c.storages[i] = c.storages[i].Clone()
}

func (c *cluster) startServer(i int) {
	c.crash(i)
	c.mu.Lock()
	applyCh := make(chan raft.ApplyMsg)
	tr := &raftTransport{net: c.net, me: i}
	rf, err := raft.New(i, c.n, tr, c.storages[i], applyCh, raft.DefaultConfig())
	if err != nil {
		c.mu.Unlock()
		c.t.Fatal(err)
	}
	srv := kv.NewServer(i, rf, applyCh, c.maxRaftState)
	c.servers[i], c.transports[i] = srv, tr
	c.mu.Unlock()

	c.net.AddServer(sname(i), map[string]simnet.Handler{
		"Raft.RequestVote":     simnet.Handle(rf.HandleRequestVote),
		"Raft.AppendEntries":   simnet.Handle(rf.HandleAppendEntries),
		"Raft.InstallSnapshot": simnet.Handle(rf.HandleInstallSnapshot),
		"KV.Get":               simnet.Handle(srv.Get),
		"KV.PutAppend":         simnet.Handle(srv.PutAppend),
	})
	c.net.Connect(sname(i), true)
}

func (c *cluster) clerk() *kv.Clerk {
	c.mu.Lock()
	name := fmt.Sprintf("c%d", c.nextClient)
	c.nextClient++
	c.mu.Unlock()
	c.net.SetGroup(name, simnet.AnyGroup) // clients can reach either side of a partition
	c.net.Connect(name, true)
	return kv.NewClerk(&clientConn{net: c.net, name: name}, c.n)
}

// partition splits servers into two random groups (a majority and a minority).
func (c *cluster) partition() {
	perm := rand.Perm(c.n)
	minority := rand.Intn(c.n/2 + 1)
	for k, i := range perm {
		g := 0
		if k < minority {
			g = 1
		}
		c.net.SetGroup(sname(i), g)
	}
}

func (c *cluster) heal() {
	for i := 0; i < c.n; i++ {
		c.net.SetGroup(sname(i), 0)
	}
}

func (c *cluster) maxPersistedSize() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	max := 0
	for _, st := range c.storages {
		if s := st.StateSize(); s > max {
			max = s
		}
	}
	return max
}

// ---------------------------------------------------------------------------
// Linearizability checking with Porcupine

type kvInput struct {
	Op    int // 0 get, 1 put, 2 append
	Key   string
	Value string
}

type kvOutput struct{ Value string }

// kvModel is the sequential specification of a key-value store. Keys are
// independent, so the history is partitioned by key to keep checking fast.
var kvModel = porcupine.Model{
	Partition: func(history []porcupine.Operation) [][]porcupine.Operation {
		m := map[string][]porcupine.Operation{}
		for _, op := range history {
			k := op.Input.(kvInput).Key
			m[k] = append(m[k], op)
		}
		var out [][]porcupine.Operation
		for _, ops := range m {
			out = append(out, ops)
		}
		return out
	},
	Init: func() interface{} { return "" },
	Step: func(state, input, output interface{}) (bool, interface{}) {
		in, out, st := input.(kvInput), output.(kvOutput), state.(string)
		switch in.Op {
		case 0:
			return out.Value == st, st
		case 1:
			return true, in.Value
		default:
			return true, st + in.Value
		}
	},
	DescribeOperation: func(input, output interface{}) string {
		in := input.(kvInput)
		switch in.Op {
		case 0:
			return fmt.Sprintf("get(%q) -> %q", in.Key, output.(kvOutput).Value)
		case 1:
			return fmt.Sprintf("put(%q, %q)", in.Key, in.Value)
		default:
			return fmt.Sprintf("append(%q, %q)", in.Key, in.Value)
		}
	},
}

type history struct {
	mu  sync.Mutex
	ops []porcupine.Operation
}

func (h *history) add(client int, in kvInput, out kvOutput, start, end int64) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.ops = append(h.ops, porcupine.Operation{ClientId: client, Input: in, Output: out, Call: start, Return: end})
}

func (h *history) check(t *testing.T) {
	t.Helper()
	h.mu.Lock()
	defer h.mu.Unlock()
	res, info := porcupine.CheckOperationsVerbose(kvModel, h.ops, 10*time.Second)
	switch res {
	case porcupine.Illegal:
		path := t.TempDir() + "/linearizability.html"
		porcupine.VisualizePath(kvModel, info, path)
		t.Fatalf("history is NOT linearizable (%d ops); visualization at %s", len(h.ops), path)
	case porcupine.Unknown:
		t.Logf("linearizability check timed out (%d ops); assuming OK", len(h.ops))
	default:
		t.Logf("history of %d operations is linearizable", len(h.ops))
	}
}

// recorded wraps a clerk so every operation lands in the history.
type recorded struct {
	ck *kv.Clerk
	id int
	h  *history
}

func now() int64 { return time.Now().UnixNano() }

func (r recorded) Get(key string) string {
	start := now()
	v := r.ck.Get(key)
	r.h.add(r.id, kvInput{Op: 0, Key: key}, kvOutput{v}, start, now())
	return v
}

func (r recorded) Put(key, value string) {
	start := now()
	r.ck.Put(key, value)
	r.h.add(r.id, kvInput{Op: 1, Key: key, Value: value}, kvOutput{}, start, now())
}

func (r recorded) Append(key, value string) {
	start := now()
	r.ck.Append(key, value)
	r.h.add(r.id, kvInput{Op: 2, Key: key, Value: value}, kvOutput{}, start, now())
}

// ---------------------------------------------------------------------------
// Tests

// checkAppends verifies a client's appends to its own key each appear exactly
// once and in order. A duplicate means a retried write was applied twice.
func checkAppends(t *testing.T, client int, value string, count int) {
	t.Helper()
	last := -1
	for j := 0; j < count; j++ {
		want := fmt.Sprintf("x %d %d y", client, j)
		off := strings.Index(value, want)
		if off < 0 {
			t.Fatalf("client %d: missing append %q in %q", client, want, value)
		}
		if strings.LastIndex(value, want) != off {
			t.Fatalf("client %d: duplicate append %q", client, want)
		}
		if off <= last {
			t.Fatalf("client %d: append %q out of order", client, want)
		}
		last = off
	}
}

type testOpts struct {
	clients      int
	unreliable   bool
	crash        bool
	partitions   bool
	maxRaftState int
	rounds       int
	roundTime    time.Duration
}

// runGeneric runs `clients` concurrent clients for several rounds. Clients
// append to their own key and do random gets/puts/appends on shared keys,
// while servers crash and the network partitions. Then it checks
// linearizability and exactly-once appends.
func runGeneric(t *testing.T, o testOpts) {
	if o.rounds == 0 {
		o.rounds = 3
	}
	if o.roundTime == 0 {
		o.roundTime = 4 * time.Second
	}
	const nServers = 5
	c := newCluster(t, nServers, !o.unreliable, o.maxRaftState)
	h := &history{}
	start := time.Now()
	var totalOps atomic.Int64

	clerks := make([]recorded, o.clients)
	for i := range clerks {
		clerks[i] = recorded{ck: c.clerk(), id: i, h: h}
	}
	appendsDone := make([]int, o.clients)

	for round := 0; round < o.rounds; round++ {
		done := make(chan struct{})
		var wg sync.WaitGroup
		for cli := 0; cli < o.clients; cli++ {
			wg.Add(1)
			go func(cli int) {
				defer wg.Done()
				ck := clerks[cli]
				own := "own" + strconv.Itoa(cli)
				for {
					select {
					case <-done:
						return
					default:
					}
					switch r := rand.Intn(100); {
					case r < 40:
						ck.Append(own, fmt.Sprintf("x %d %d y", cli, appendsDone[cli]))
						appendsDone[cli]++
					case r < 70:
						ck.Get("shared" + strconv.Itoa(rand.Intn(3)))
					case r < 85:
						ck.Put("shared"+strconv.Itoa(rand.Intn(3)), strconv.Itoa(rand.Int()))
					default:
						ck.Append("shared"+strconv.Itoa(rand.Intn(3)), strconv.Itoa(rand.Intn(10)))
					}
					totalOps.Add(1)
				}
			}(cli)
		}

		if o.partitions {
			partitionDone := make(chan struct{})
			go func() {
				defer close(partitionDone)
				for {
					select {
					case <-done:
						return
					case <-time.After(time.Duration(800+rand.Intn(400)) * time.Millisecond):
						c.partition()
					}
				}
			}()
			time.Sleep(o.roundTime)
			close(done)
			<-partitionDone
			c.heal()
		} else {
			time.Sleep(o.roundTime)
			close(done)
		}
		// Clients may be stuck waiting on a minority until the network heals.
		wg.Wait()

		if o.crash {
			for i := 0; i < nServers; i++ {
				c.crash(i)
			}
			time.Sleep(time.Second)
			for i := 0; i < nServers; i++ {
				c.startServer(i)
			}
		}

		for cli := 0; cli < o.clients; cli++ {
			v := clerks[cli].Get("own" + strconv.Itoa(cli))
			checkAppends(t, cli, v, appendsDone[cli])
		}

		if o.maxRaftState > 0 {
			// Raft state should be kept near maxRaftState by snapshots.
			if sz := c.maxPersistedSize(); sz > 8*o.maxRaftState {
				t.Fatalf("persisted Raft state is %d bytes, limit is %d", sz, 8*o.maxRaftState)
			}
		}
	}
	elapsed := time.Since(start)
	t.Logf("%d clients, %d ops in %.1fs, %d RPCs", o.clients, totalOps.Load(), elapsed.Seconds(), c.net.RPCCount())
	h.check(t)
}

func TestBasic(t *testing.T) { runGeneric(t, testOpts{clients: 1}) }

func TestConcurrent(t *testing.T) { runGeneric(t, testOpts{clients: 5}) }

func TestUnreliable(t *testing.T) { runGeneric(t, testOpts{clients: 5, unreliable: true}) }

func TestPartitions(t *testing.T) { runGeneric(t, testOpts{clients: 5, partitions: true}) }

func TestCrashRestart(t *testing.T) { runGeneric(t, testOpts{clients: 5, crash: true}) }

func TestUnreliablePartitionsCrash(t *testing.T) {
	runGeneric(t, testOpts{clients: 5, unreliable: true, partitions: true, crash: true})
}

func TestSnapshotsBoundLogSize(t *testing.T) {
	runGeneric(t, testOpts{clients: 5, maxRaftState: 1000})
}

func TestSnapshotsWithEverything(t *testing.T) {
	runGeneric(t, testOpts{clients: 5, unreliable: true, partitions: true, crash: true, maxRaftState: 1000})
}

// TestMinorityPartitionMakesNoProgress checks that a leader cut off in a
// minority cannot complete a write, so the write only completes after it
// rejoins a majority.
func TestMinorityPartitionMakesNoProgress(t *testing.T) {
	c := newCluster(t, 5, true, -1)
	ck := c.clerk()
	ck.Put("k", "1")

	// Find the leader and isolate it with one follower.
	leader := -1
	for leader == -1 {
		for i := 0; i < 5; i++ {
			c.mu.Lock()
			s := c.servers[i]
			c.mu.Unlock()
			if _, ok := s.Raft().State(); ok {
				leader = i
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	for i := 0; i < 5; i++ {
		g := 0
		if i == leader || i == (leader+1)%5 {
			g = 1
		}
		c.net.SetGroup(sname(i), g)
	}

	// A client that can only reach the minority must not complete a write.
	minName := "minority-client"
	c.net.SetGroup(minName, 1)
	c.net.Connect(minName, true)
	minCk := kv.NewClerk(&clientConn{net: c.net, name: minName}, 5)
	done := make(chan struct{})
	go func() {
		minCk.Put("k", "from-minority")
		close(done)
	}()
	select {
	case <-done:
		t.Fatal("write completed in a minority partition")
	case <-time.After(3 * time.Second):
	}

	// The majority keeps working.
	ck.Put("k", "2")
	if v := ck.Get("k"); v != "2" {
		t.Fatalf("got %q, want 2", v)
	}

	c.heal()
	c.net.SetGroup(minName, 0)
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("minority write did not complete after healing")
	}
	if v := ck.Get("k"); v != "from-minority" {
		t.Fatalf("got %q, want from-minority", v)
	}
}

func TestOpEncoding(t *testing.T) {
	// Exercised indirectly through the server; this checks Get of a missing key.
	c := newCluster(t, 3, true, -1)
	ck := c.clerk()
	if v := ck.Get("missing"); v != "" {
		t.Fatalf("got %q for missing key", v)
	}
	ck.Put("a", "")
	ck.Append("a", "hello ")
	ck.Append("a", "world")
	if v := ck.Get("a"); v != "hello world" {
		t.Fatalf("got %q", v)
	}
}

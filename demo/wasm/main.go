//go:build js && wasm

// Command wasm runs a five-server raftkv cluster inside the browser. It is
// the real raft and kv code over the simulated network used by the tests,
// slowed down so elections and replication can be watched. The page calls
// the functions exported on the global `raftkv` object.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"sort"
	"sync"
	"sync/atomic"
	"syscall/js"
	"time"

	"github.com/RahulAsati123/raftkv/internal/simnet"
	"github.com/RahulAsati123/raftkv/kv"
	"github.com/RahulAsati123/raftkv/raft"
)

const (
	nServers     = 5
	maxRaftState = 1500 // small, so snapshots happen after a handful of writes
	clientName   = "client"
)

// Slow timings so a person can follow what happens.
var demoConfig = raft.Config{
	HeartbeatInterval:   600 * time.Millisecond,
	ElectionTimeoutMin:  2500 * time.Millisecond,
	ElectionTimeoutMax:  4500 * time.Millisecond,
	RPCTimeout:          1500 * time.Millisecond,
	MaxEntriesPerAppend: 64,
}

func name(i int) string { return fmt.Sprintf("s%d", i) }

type transport struct {
	net  *simnet.Network
	me   int
	dead atomic.Bool
}

var errDead = errors.New("dead")

func (t *transport) RequestVote(ctx context.Context, p int, a *raft.RequestVoteArgs) (*raft.RequestVoteReply, error) {
	if t.dead.Load() {
		return nil, errDead
	}
	r := &raft.RequestVoteReply{}
	return r, t.net.Call(ctx, name(t.me), name(p), "RequestVote", a, r)
}

func (t *transport) AppendEntries(ctx context.Context, p int, a *raft.AppendEntriesArgs) (*raft.AppendEntriesReply, error) {
	if t.dead.Load() {
		return nil, errDead
	}
	r := &raft.AppendEntriesReply{}
	return r, t.net.Call(ctx, name(t.me), name(p), "AppendEntries", a, r)
}

func (t *transport) InstallSnapshot(ctx context.Context, p int, a *raft.InstallSnapshotArgs) (*raft.InstallSnapshotReply, error) {
	if t.dead.Load() {
		return nil, errDead
	}
	r := &raft.InstallSnapshotReply{}
	return r, t.net.Call(ctx, name(t.me), name(p), "InstallSnapshot", a, r)
}

type clientConn struct{ net *simnet.Network }

func (c clientConn) Get(ctx context.Context, s int, a *kv.GetArgs) (*kv.GetReply, error) {
	r := &kv.GetReply{}
	return r, c.net.Call(ctx, clientName, name(s), "Get", a, r)
}

func (c clientConn) PutAppend(ctx context.Context, s int, a *kv.PutAppendArgs) (*kv.PutAppendReply, error) {
	r := &kv.PutAppendReply{}
	return r, c.net.Call(ctx, clientName, name(s), "PutAppend", a, r)
}

type cluster struct {
	net *simnet.Network

	mu         sync.Mutex
	servers    []*kv.Server
	rafts      []*raft.Raft
	storages   []*raft.MemoryStorage
	transports []*transport
	connected  []bool
	group      []int
	events     []simnet.Event
	unreliable bool
	clerk      *kv.Clerk
}

func newCluster() *cluster {
	c := &cluster{
		net:        simnet.New(),
		servers:    make([]*kv.Server, nServers),
		rafts:      make([]*raft.Raft, nServers),
		storages:   make([]*raft.MemoryStorage, nServers),
		transports: make([]*transport, nServers),
		connected:  make([]bool, nServers),
		group:      make([]int, nServers),
	}
	c.net.SetObserver(func(e simnet.Event) {
		c.mu.Lock()
		if len(c.events) < 500 {
			c.events = append(c.events, e)
		}
		c.mu.Unlock()
	})
	for i := 0; i < nServers; i++ {
		c.storages[i] = raft.NewMemoryStorage()
		c.start(i)
	}
	c.net.SetGroup(clientName, simnet.AnyGroup)
	c.net.Connect(clientName, true)
	c.clerk = kv.NewClerk(clientConn{c.net}, nServers)
	c.clerk.RPCTimeout = 2 * time.Second
	return c
}

func (c *cluster) start(i int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.servers[i] != nil {
		return
	}
	applyCh := make(chan raft.ApplyMsg)
	tr := &transport{net: c.net, me: i}
	rf, err := raft.New(i, nServers, tr, c.storages[i], applyCh, demoConfig)
	if err != nil {
		panic(err)
	}
	srv := kv.NewServer(i, rf, applyCh, maxRaftState)
	c.servers[i], c.rafts[i], c.transports[i] = srv, rf, tr
	c.net.AddServer(name(i), map[string]simnet.Handler{
		"RequestVote":     simnet.Handle(rf.HandleRequestVote),
		"AppendEntries":   simnet.Handle(rf.HandleAppendEntries),
		"InstallSnapshot": simnet.Handle(rf.HandleInstallSnapshot),
		"Get":             simnet.Handle(srv.Get),
		"PutAppend":       simnet.Handle(srv.PutAppend),
	})
	c.connected[i] = true
	c.net.Connect(name(i), true)
}

// crash kills server i, keeping only what it had saved to "disk".
func (c *cluster) crash(i int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.servers[i] == nil {
		return
	}
	c.net.RemoveServer(name(i))
	c.transports[i].dead.Store(true)
	c.servers[i].Kill()
	c.servers[i], c.rafts[i] = nil, nil
	c.storages[i] = c.storages[i].Clone()
}

func (c *cluster) setConnected(i int, on bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.connected[i] = on
	c.net.Connect(name(i), on)
}

// partition puts servers into group 1 (true) or 0 (false).
func (c *cluster) partition(minority []int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	in := map[int]bool{}
	for _, i := range minority {
		in[i] = true
	}
	for i := 0; i < nServers; i++ {
		g := 0
		if in[i] {
			g = 1
		}
		c.group[i] = g
		c.net.SetGroup(name(i), g)
	}
}

func (c *cluster) heal() {
	c.partition(nil)
	for i := 0; i < nServers; i++ {
		c.setConnected(i, true)
	}
}

func (c *cluster) leader() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	best, bestTerm := -1, -1
	for i, rf := range c.rafts {
		if rf == nil || !c.connected[i] {
			continue
		}
		if t, ok := rf.State(); ok && t > bestTerm {
			best, bestTerm = i, t
		}
	}
	return best
}

type entryView struct {
	Index int    `json:"index"`
	Term  int    `json:"term"`
	Cmd   string `json:"cmd"`
}

type nodeView struct {
	ID        int               `json:"id"`
	Alive     bool              `json:"alive"`
	Connected bool              `json:"connected"`
	Group     int               `json:"group"`
	Status    *raft.Status      `json:"status,omitempty"`
	Log       []entryView       `json:"log"`
	Data      map[string]string `json:"data"`
}

type stateView struct {
	Nodes      []nodeView     `json:"nodes"`
	Events     []simnet.Event `json:"events"`
	Unreliable bool           `json:"unreliable"`
}

func (c *cluster) state() string {
	c.mu.Lock()
	rafts := append([]*raft.Raft(nil), c.rafts...)
	servers := append([]*kv.Server(nil), c.servers...)
	conn := append([]bool(nil), c.connected...)
	group := append([]int(nil), c.group...)
	events := c.events
	c.events = nil
	unreliable := c.unreliable
	c.mu.Unlock()

	st := stateView{Events: events, Unreliable: unreliable}
	if st.Events == nil {
		st.Events = []simnet.Event{}
	}
	for i := 0; i < nServers; i++ {
		v := nodeView{ID: i, Alive: rafts[i] != nil, Connected: conn[i], Group: group[i], Log: []entryView{}, Data: map[string]string{}}
		if rafts[i] != nil {
			s := rafts[i].Status()
			v.Status = &s
			for _, e := range rafts[i].LogTail(12) {
				v.Log = append(v.Log, entryView{e.Index, e.Term, kv.DescribeCommand(e.Command)})
			}
			v.Data = servers[i].Data()
		}
		st.Nodes = append(st.Nodes, v)
	}
	b, _ := json.Marshal(st)
	return string(b)
}

// ---------------------------------------------------------------------------
// JavaScript bindings

func promise(f func() (string, error)) js.Value {
	return js.Global().Get("Promise").New(js.FuncOf(func(_ js.Value, args []js.Value) any {
		resolve, reject := args[0], args[1]
		go func() {
			v, err := f()
			if err != nil {
				reject.Invoke(err.Error())
				return
			}
			resolve.Invoke(v)
		}()
		return nil
	}))
}

func main() {
	c := newCluster()
	intArg := func(args []js.Value) int { return args[0].Int() }
	fns := map[string]func(args []js.Value) any{
		"state":   func([]js.Value) any { return c.state() },
		"crash":   func(a []js.Value) any { c.crash(intArg(a)); return nil },
		"restart": func(a []js.Value) any { c.start(intArg(a)); return nil },
		"connect": func(a []js.Value) any { c.setConnected(intArg(a), true); return nil },
		"disconnect": func(a []js.Value) any {
			c.setConnected(intArg(a), false)
			return nil
		},
		"heal": func([]js.Value) any { c.heal(); return nil },
		// partitionLeader isolates the leader with one follower: a minority
		// that cannot commit, while the other three elect a new leader.
		"partitionLeader": func([]js.Value) any {
			l := c.leader()
			if l < 0 {
				return "no leader to partition"
			}
			c.partition([]int{l, (l + 1) % nServers})
			return nil
		},
		"crashLeader": func([]js.Value) any {
			l := c.leader()
			if l < 0 {
				return "no leader to crash"
			}
			c.crash(l)
			return nil
		},
		"setUnreliable": func(a []js.Value) any {
			on := a[0].Bool()
			c.mu.Lock()
			c.unreliable = on
			c.mu.Unlock()
			c.net.SetReliable(!on)
			return nil
		},
		"put": func(a []js.Value) any {
			k, v := a[0].String(), a[1].String()
			return promise(func() (string, error) { c.clerk.Put(k, v); return "OK", nil })
		},
		"append": func(a []js.Value) any {
			k, v := a[0].String(), a[1].String()
			return promise(func() (string, error) { c.clerk.Append(k, v); return "OK", nil })
		},
		"get": func(a []js.Value) any {
			k := a[0].String()
			return promise(func() (string, error) { return c.clerk.Get(k), nil })
		},
		"randomWrites": func(a []js.Value) any {
			n := intArg(a)
			return promise(func() (string, error) {
				keys := []string{"apple", "banana", "cherry", "date"}
				for i := 0; i < n; i++ {
					c.clerk.Put(keys[rand.Intn(len(keys))], fmt.Sprint(rand.Intn(100)))
				}
				return fmt.Sprintf("%d writes done", n), nil
			})
		},
	}
	obj := js.Global().Get("Object").New()
	names := make([]string, 0, len(fns))
	for k := range fns {
		names = append(names, k)
	}
	sort.Strings(names)
	for _, k := range names {
		f := fns[k]
		obj.Set(k, js.FuncOf(func(_ js.Value, args []js.Value) any { return f(args) }))
	}
	js.Global().Set("raftkv", obj)
	js.Global().Call("dispatchEvent", js.Global().Get("Event").New("raftkv-ready"))
	select {}
}

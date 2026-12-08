// Package simnet is an in-memory network for testing distributed code. It
// can drop, delay and reorder messages and partition servers, and it pushes
// every request and reply through gob encoding so servers never share memory
// (just like over a real wire).
package simnet

import (
	"bytes"
	"context"
	"encoding/gob"
	"errors"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"
)

// ErrUnreachable is returned when a message is lost or the target is down.
var ErrUnreachable = errors.New("simnet: unreachable")

// Handler serves one RPC method: it receives gob-encoded args and returns a
// gob-encoded reply. Use Handle to build one from a typed function.
type Handler func(args []byte) ([]byte, error)

// Handle adapts a typed handler func(*Args) *Reply to a Handler.
func Handle[A any, R any](f func(*A) *R) Handler {
	return func(b []byte) ([]byte, error) {
		var a A
		if err := gob.NewDecoder(bytes.NewReader(b)).Decode(&a); err != nil {
			return nil, err
		}
		return encode(f(&a))
	}
}

type server struct {
	handlers map[string]Handler
	gen      uint64
}

type Network struct {
	mu             sync.Mutex
	reliable       bool
	longDelays     bool // unreachable calls take a long time to fail, like real timeouts
	longReordering bool // some replies are held back a long time
	servers        map[string]*server
	connected      map[string]bool
	group          map[string]int // partition group; nodes talk only within a group
	gen            uint64

	rpcCount  atomic.Int64
	byteCount atomic.Int64

	observer func(Event)
}

// Event describes one finished call, for visualizations.
type Event struct {
	From, To, Method string
	Delivered        bool // false if the request or reply was lost
}

// SetObserver registers f to be called after every call completes.
func (n *Network) SetObserver(f func(Event)) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.observer = f
}

func New() *Network {
	return &Network{reliable: true, servers: map[string]*server{}, connected: map[string]bool{}, group: map[string]int{}}
}

func (n *Network) SetReliable(r bool) {
	n.mu.Lock()
	n.reliable = r
	n.mu.Unlock()
}

func (n *Network) SetLongDelays(on bool) {
	n.mu.Lock()
	n.longDelays = on
	n.mu.Unlock()
}

func (n *Network) SetLongReordering(on bool) {
	n.mu.Lock()
	n.longReordering = on
	n.mu.Unlock()
}

// AddServer registers (or replaces) a server's handlers. A replaced server's
// in-flight calls fail, as if the old process crashed.
func (n *Network) AddServer(name string, handlers map[string]Handler) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.gen++
	n.servers[name] = &server{handlers: handlers, gen: n.gen}
	if _, ok := n.connected[name]; !ok {
		n.connected[name] = true
	}
}

func (n *Network) RemoveServer(name string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	delete(n.servers, name)
}

// Connect attaches or detaches a node (server or client) in both directions.
func (n *Network) Connect(name string, on bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.connected[name] = on
}

// AnyGroup marks a node (typically a client) that can reach every group.
const AnyGroup = -1

// SetGroup puts a node into a partition group. Nodes in different groups
// cannot talk, unless one of them is in AnyGroup. All nodes start in group 0.
func (n *Network) SetGroup(name string, g int) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.group[name] = g
}

// reachable reports whether from can talk to to (caller holds mu).
func (n *Network) reachable(from, to string) bool {
	gf, gt := n.group[from], n.group[to]
	return n.connected[from] && n.connected[to] && (gf == AnyGroup || gt == AnyGroup || gf == gt)
}

func (n *Network) RPCCount() int64  { return n.rpcCount.Load() }
func (n *Network) ByteCount() int64 { return n.byteCount.Load() }

// Call sends method(args) from node `from` to server `to` and decodes the
// result into reply. It returns ErrUnreachable if either side is
// disconnected, the target is down, or the message is dropped.
func (n *Network) Call(ctx context.Context, from, to, method string, args, reply any) (err error) {
	n.rpcCount.Add(1)
	n.mu.Lock()
	obs := n.observer
	n.mu.Unlock()
	if obs != nil {
		defer func() { obs(Event{From: from, To: to, Method: method, Delivered: err == nil}) }()
	}
	req, err := encode(args)
	if err != nil {
		return err
	}
	n.byteCount.Add(int64(len(req)))

	n.mu.Lock()
	reliable, longDelays, longReorder := n.reliable, n.longDelays, n.longReordering
	srv := n.servers[to]
	ok := srv != nil && n.reachable(from, to)
	n.mu.Unlock()

	if !ok {
		// Make failures take time, like a real network timeout.
		ms := rand.Intn(100)
		if longDelays {
			ms = rand.Intn(7000)
		}
		sleep(ctx, time.Duration(ms)*time.Millisecond)
		return ErrUnreachable
	}
	if !reliable {
		sleep(ctx, time.Duration(rand.Intn(27))*time.Millisecond)
		if rand.Intn(1000) < 100 {
			return ErrUnreachable // request dropped
		}
	}
	h := srv.handlers[method]
	if h == nil {
		return errors.New("simnet: unknown method " + method)
	}

	type result struct {
		b   []byte
		err error
	}
	done := make(chan result, 1)
	go func() {
		b, err := h(req)
		done <- result{b, err}
	}()

	var res result
	select {
	case res = <-done:
	case <-ctx.Done():
		return ctx.Err()
	}
	if res.err != nil {
		return res.err
	}

	// The server may have crashed or been cut off while handling the call.
	n.mu.Lock()
	cur := n.servers[to]
	ok = cur != nil && cur.gen == srv.gen && n.reachable(from, to)
	n.mu.Unlock()
	if !ok {
		return ErrUnreachable
	}
	if !reliable && rand.Intn(1000) < 100 {
		return ErrUnreachable // reply dropped
	}
	if longReorder && rand.Intn(900) < 600 {
		sleep(ctx, time.Duration(200+rand.Intn(1+rand.Intn(2000)))*time.Millisecond)
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
	n.byteCount.Add(int64(len(res.b)))
	return gob.NewDecoder(bytes.NewReader(res.b)).Decode(reply)
}

func encode(v any) ([]byte, error) {
	var buf bytes.Buffer
	err := gob.NewEncoder(&buf).Encode(v)
	return buf.Bytes(), err
}

func sleep(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
	case <-ctx.Done():
	}
}

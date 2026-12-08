package node_test

import (
	"context"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/RahulAsati123/raftkv/client"
	"github.com/RahulAsati123/raftkv/grpcnet"
	"github.com/RahulAsati123/raftkv/kv"
	"github.com/RahulAsati123/raftkv/node"
	"github.com/RahulAsati123/raftkv/shard"
)

func freePorts(t *testing.T, n int) []string {
	t.Helper()
	var addrs []string
	var ls []net.Listener
	for i := 0; i < n; i++ {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		ls = append(ls, l)
		addrs = append(addrs, l.Addr().String())
	}
	for _, l := range ls {
		l.Close()
	}
	return addrs
}

type testCluster struct {
	t     *testing.T
	cfg   *shard.Config
	dir   string
	mu    sync.Mutex
	nodes map[[2]int]*node.Node
}

func startCluster(t *testing.T, groups, replicas int) *testCluster {
	addrs := freePorts(t, groups*replicas)
	cfg := &shard.Config{}
	for g := 0; g < groups; g++ {
		cfg.Groups = append(cfg.Groups, shard.Group{ID: g, Peers: addrs[g*replicas : (g+1)*replicas]})
	}
	c := &testCluster{t: t, cfg: cfg, dir: t.TempDir(), nodes: map[[2]int]*node.Node{}}
	for g := 0; g < groups; g++ {
		for r := 0; r < replicas; r++ {
			c.start(g, r)
		}
	}
	t.Cleanup(func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		for _, n := range c.nodes {
			n.Stop()
		}
	})
	return c
}

func (c *testCluster) start(g, r int) {
	c.t.Helper()
	n, err := node.Start(node.Options{Config: c.cfg, GroupID: g, ReplicaID: r, DataDir: c.dir, MaxRaftState: 64 << 10})
	if err != nil {
		c.t.Fatal(err)
	}
	c.mu.Lock()
	c.nodes[[2]int{g, r}] = n
	c.mu.Unlock()
}

func (c *testCluster) stop(g, r int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if n := c.nodes[[2]int{g, r}]; n != nil {
		n.Stop()
		delete(c.nodes, [2]int{g, r})
	}
}

// leader polls a group's Status RPC until one replica reports leadership.
func (c *testCluster) leader(g int) int {
	c.t.Helper()
	grp, _ := c.cfg.Group(g)
	conn := grpcnet.NewKVConn(grp.Peers)
	defer conn.Close()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		for r := range grp.Peers {
			ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
			st, err := conn.Status(ctx, r)
			cancel()
			if err == nil && st.IsLeader {
				return r
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	c.t.Fatalf("group %d has no leader", g)
	return -1
}

func TestEndToEndOverGRPC(t *testing.T) {
	c := startCluster(t, 2, 3)
	cl, err := client.New(c.cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()

	// Writes land in both groups.
	perGroup := map[int]int{}
	for i := 0; i < 200; i++ {
		k := fmt.Sprintf("key-%d", i)
		cl.Put(k, fmt.Sprintf("v%d", i))
		perGroup[cl.GroupFor(k)]++
	}
	if len(perGroup) != 2 {
		t.Fatalf("keys did not spread over both groups: %v", perGroup)
	}
	t.Logf("keys per group: %v", perGroup)

	// Crash the leader of each group; the others elect a new one.
	for g := 0; g < 2; g++ {
		c.stop(g, c.leader(g))
	}
	for i := 0; i < 200; i++ {
		cl.Append(fmt.Sprintf("key-%d", i), "+")
	}

	// Restart everything from disk and check every value survived.
	for g := 0; g < 2; g++ {
		for r := 0; r < 3; r++ {
			c.stop(g, r)
		}
	}
	for g := 0; g < 2; g++ {
		for r := 0; r < 3; r++ {
			c.start(g, r)
		}
	}
	for i := 0; i < 200; i++ {
		k := fmt.Sprintf("key-%d", i)
		if got, want := cl.Get(k), fmt.Sprintf("v%d+", i); got != want {
			t.Fatalf("%s = %q, want %q", k, got, want)
		}
	}
}

// TestWrongGroupIsRejected sends a write straight to the group that does
// not own the key; the server must refuse it rather than store it.
func TestWrongGroupIsRejected(t *testing.T) {
	c := startCluster(t, 2, 1)
	cl, err := client.New(c.cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()

	key := "some-key"
	wrong, _ := c.cfg.Group(1 - cl.GroupFor(key))
	conn := grpcnet.NewKVConn(wrong.Peers)
	defer conn.Close()
	r, err := conn.PutAppend(context.Background(), 0, &kv.PutAppendArgs{Key: key, Value: "x", ClientID: 1, Seq: 1})
	if err != nil {
		t.Fatal(err)
	}
	if r.Err != kv.ErrWrongGroup {
		t.Fatalf("got %q, want %q", r.Err, kv.ErrWrongGroup)
	}
}

// Package node runs one replica: durable storage, a Raft peer, the key-value
// state machine and a gRPC server for both peer and client traffic.
package node

import (
	"fmt"
	"log"
	"net"
	"path/filepath"

	"google.golang.org/grpc"

	"github.com/RahulAsati123/raftkv/grpcnet"
	"github.com/RahulAsati123/raftkv/kv"
	pb "github.com/RahulAsati123/raftkv/proto/raftkvpb"
	"github.com/RahulAsati123/raftkv/raft"
	"github.com/RahulAsati123/raftkv/shard"
)

type Options struct {
	Config    *shard.Config
	GroupID   int
	ReplicaID int
	DataDir   string
	// Listen overrides the address to listen on (default: this replica's
	// address from the config). Useful in containers ("0.0.0.0:7000").
	Listen string
	// MaxRaftState triggers a snapshot when Raft's state grows past this many
	// bytes. 0 picks a default; -1 disables snapshots.
	MaxRaftState int
	Raft         raft.Config
}

type Node struct {
	grpc   *grpc.Server
	kv     *kv.Server
	trans  *grpcnet.RaftTransport
	Addr   net.Addr
	served chan error
}

func Start(o Options) (*Node, error) {
	g, ok := o.Config.Group(o.GroupID)
	if !ok {
		return nil, fmt.Errorf("group %d not in config", o.GroupID)
	}
	if o.ReplicaID < 0 || o.ReplicaID >= len(g.Peers) {
		return nil, fmt.Errorf("replica %d not in group %d", o.ReplicaID, o.GroupID)
	}
	if o.MaxRaftState == 0 {
		o.MaxRaftState = 4 << 20
	}
	if o.Raft.HeartbeatInterval == 0 {
		o.Raft = raft.DefaultConfig()
	}

	storage, err := raft.OpenFileStorage(filepath.Join(o.DataDir, fmt.Sprintf("group%d-replica%d", o.GroupID, o.ReplicaID)))
	if err != nil {
		return nil, err
	}
	addr := o.Listen
	if addr == "" {
		addr = g.Peers[o.ReplicaID]
	}
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}

	trans := grpcnet.NewRaftTransport(g.Peers)
	raftSvc := &grpcnet.RaftService{}
	applyCh := make(chan raft.ApplyMsg, 256)
	rf, err := raft.New(o.ReplicaID, len(g.Peers), trans, storage, applyCh, o.Raft)
	if err != nil {
		lis.Close()
		return nil, err
	}
	raftSvc.Attach(rf)
	srv := kv.NewServer(o.ReplicaID, rf, applyCh, o.MaxRaftState)
	if len(o.Config.Groups) > 1 {
		ring, gid := o.Config.Ring(), o.GroupID
		srv.SetKeyFilter(func(key string) bool { return ring.Lookup(key) == gid })
	}

	gs := grpcnet.NewServer()
	pb.RegisterRaftServer(gs, raftSvc)
	pb.RegisterKVServer(gs, &grpcnet.KVService{ID: o.ReplicaID, Srv: srv})
	n := &Node{grpc: gs, kv: srv, trans: trans, Addr: lis.Addr(), served: make(chan error, 1)}
	go func() { n.served <- gs.Serve(lis) }()
	log.Printf("group %d replica %d serving on %s", o.GroupID, o.ReplicaID, lis.Addr())
	return n, nil
}

// Wait blocks until the gRPC server stops.
func (n *Node) Wait() error { return <-n.served }

// Stop shuts the replica down immediately, like a crash: in-flight requests
// are dropped, but everything Raft acknowledged is already on disk.
func (n *Node) Stop() {
	n.grpc.Stop()
	n.kv.Kill()
	n.trans.Close()
}

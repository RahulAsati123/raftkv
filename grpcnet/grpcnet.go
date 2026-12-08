// Package grpcnet carries Raft and key-value RPCs over gRPC.
package grpcnet

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/RahulAsati123/raftkv/kv"
	pb "github.com/RahulAsati123/raftkv/proto/raftkvpb"
	"github.com/RahulAsati123/raftkv/raft"
)

// maxMsgSize allows large AppendEntries batches and snapshots.
const maxMsgSize = 64 << 20

func dial(addr string) (*grpc.ClientConn, error) {
	return grpc.NewClient(addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(maxMsgSize), grpc.MaxCallSendMsgSize(maxMsgSize)),
	)
}

// NewServer returns a gRPC server configured for this package's messages.
func NewServer() *grpc.Server {
	return grpc.NewServer(grpc.MaxRecvMsgSize(maxMsgSize), grpc.MaxSendMsgSize(maxMsgSize))
}

// conns lazily dials one connection per address and reuses it.
type conns struct {
	addrs []string
	mu    sync.Mutex
	cc    []*grpc.ClientConn
}

func newConns(addrs []string) *conns {
	return &conns{addrs: addrs, cc: make([]*grpc.ClientConn, len(addrs))}
}

func (c *conns) get(i int) (*grpc.ClientConn, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if i < 0 || i >= len(c.addrs) {
		return nil, fmt.Errorf("no server %d", i)
	}
	if c.cc[i] == nil {
		cc, err := dial(c.addrs[i])
		if err != nil {
			return nil, err
		}
		c.cc[i] = cc
	}
	return c.cc[i], nil
}

func (c *conns) Close() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, cc := range c.cc {
		if cc != nil {
			cc.Close()
		}
	}
}

// ---------------------------------------------------------------------------
// Raft: client side (implements raft.Transport)

type RaftTransport struct{ c *conns }

// NewRaftTransport sends Raft RPCs to peers[i] for peer i.
func NewRaftTransport(peers []string) *RaftTransport { return &RaftTransport{newConns(peers)} }

func (t *RaftTransport) Close() { t.c.Close() }

func (t *RaftTransport) RequestVote(ctx context.Context, p int, a *raft.RequestVoteArgs) (*raft.RequestVoteReply, error) {
	cc, err := t.c.get(p)
	if err != nil {
		return nil, err
	}
	r, err := pb.NewRaftClient(cc).RequestVote(ctx, &pb.RequestVoteRequest{
		Term: int64(a.Term), CandidateId: int32(a.CandidateID),
		LastLogIndex: int64(a.LastLogIndex), LastLogTerm: int64(a.LastLogTerm),
	})
	if err != nil {
		return nil, err
	}
	return &raft.RequestVoteReply{Term: int(r.Term), VoteGranted: r.VoteGranted}, nil
}

func (t *RaftTransport) AppendEntries(ctx context.Context, p int, a *raft.AppendEntriesArgs) (*raft.AppendEntriesReply, error) {
	cc, err := t.c.get(p)
	if err != nil {
		return nil, err
	}
	entries := make([]*pb.LogEntry, len(a.Entries))
	for i, e := range a.Entries {
		entries[i] = &pb.LogEntry{Term: int64(e.Term), Index: int64(e.Index), Command: e.Command}
	}
	r, err := pb.NewRaftClient(cc).AppendEntries(ctx, &pb.AppendEntriesRequest{
		Term: int64(a.Term), LeaderId: int32(a.LeaderID),
		PrevLogIndex: int64(a.PrevLogIndex), PrevLogTerm: int64(a.PrevLogTerm),
		Entries: entries, LeaderCommit: int64(a.LeaderCommit),
	})
	if err != nil {
		return nil, err
	}
	return &raft.AppendEntriesReply{
		Term: int(r.Term), Success: r.Success,
		ConflictTerm: int(r.ConflictTerm), ConflictIndex: int(r.ConflictIndex),
	}, nil
}

func (t *RaftTransport) InstallSnapshot(ctx context.Context, p int, a *raft.InstallSnapshotArgs) (*raft.InstallSnapshotReply, error) {
	cc, err := t.c.get(p)
	if err != nil {
		return nil, err
	}
	r, err := pb.NewRaftClient(cc).InstallSnapshot(ctx, &pb.InstallSnapshotRequest{
		Term: int64(a.Term), LeaderId: int32(a.LeaderID),
		LastIncludedIndex: int64(a.LastIncludedIndex), LastIncludedTerm: int64(a.LastIncludedTerm),
		Data: a.Data,
	})
	if err != nil {
		return nil, err
	}
	return &raft.InstallSnapshotReply{Term: int(r.Term)}, nil
}

// ---------------------------------------------------------------------------
// Raft: server side

// RaftService serves Raft RPCs. The Raft peer needs a transport before it
// exists and the service needs the peer, so the peer is attached afterwards
// with Attach; RPCs that arrive earlier are rejected.
type RaftService struct {
	pb.UnimplementedRaftServer
	rf atomic.Pointer[raft.Raft]
}

func (s *RaftService) Attach(rf *raft.Raft) { s.rf.Store(rf) }

var errNotReady = fmt.Errorf("raft peer not started")

func (s *RaftService) RequestVote(_ context.Context, a *pb.RequestVoteRequest) (*pb.RequestVoteResponse, error) {
	rf := s.rf.Load()
	if rf == nil {
		return nil, errNotReady
	}
	r := rf.HandleRequestVote(&raft.RequestVoteArgs{
		Term: int(a.Term), CandidateID: int(a.CandidateId),
		LastLogIndex: int(a.LastLogIndex), LastLogTerm: int(a.LastLogTerm),
	})
	return &pb.RequestVoteResponse{Term: int64(r.Term), VoteGranted: r.VoteGranted}, nil
}

func (s *RaftService) AppendEntries(_ context.Context, a *pb.AppendEntriesRequest) (*pb.AppendEntriesResponse, error) {
	rf := s.rf.Load()
	if rf == nil {
		return nil, errNotReady
	}
	entries := make([]raft.LogEntry, len(a.Entries))
	for i, e := range a.Entries {
		entries[i] = raft.LogEntry{Term: int(e.Term), Index: int(e.Index), Command: e.Command}
	}
	r := rf.HandleAppendEntries(&raft.AppendEntriesArgs{
		Term: int(a.Term), LeaderID: int(a.LeaderId),
		PrevLogIndex: int(a.PrevLogIndex), PrevLogTerm: int(a.PrevLogTerm),
		Entries: entries, LeaderCommit: int(a.LeaderCommit),
	})
	return &pb.AppendEntriesResponse{
		Term: int64(r.Term), Success: r.Success,
		ConflictTerm: int64(r.ConflictTerm), ConflictIndex: int64(r.ConflictIndex),
	}, nil
}

func (s *RaftService) InstallSnapshot(_ context.Context, a *pb.InstallSnapshotRequest) (*pb.InstallSnapshotResponse, error) {
	rf := s.rf.Load()
	if rf == nil {
		return nil, errNotReady
	}
	r := rf.HandleInstallSnapshot(&raft.InstallSnapshotArgs{
		Term: int(a.Term), LeaderID: int(a.LeaderId),
		LastIncludedIndex: int(a.LastIncludedIndex), LastIncludedTerm: int(a.LastIncludedTerm),
		Data: a.Data,
	})
	return &pb.InstallSnapshotResponse{Term: int64(r.Term)}, nil
}

// ---------------------------------------------------------------------------
// KV: server side

type KVService struct {
	pb.UnimplementedKVServer
	ID  int
	Srv *kv.Server
}

func (s *KVService) Get(_ context.Context, a *pb.GetRequest) (*pb.GetResponse, error) {
	r := s.Srv.Get(&kv.GetArgs{Key: a.Key, ClientID: a.ClientId, Seq: a.Seq})
	return &pb.GetResponse{Err: string(r.Err), Value: r.Value, LeaderHint: int32(r.LeaderHint)}, nil
}

func (s *KVService) PutAppend(_ context.Context, a *pb.PutAppendRequest) (*pb.PutAppendResponse, error) {
	r := s.Srv.PutAppend(&kv.PutAppendArgs{Key: a.Key, Value: a.Value, Append: a.Append, ClientID: a.ClientId, Seq: a.Seq})
	return &pb.PutAppendResponse{Err: string(r.Err), LeaderHint: int32(r.LeaderHint)}, nil
}

func (s *KVService) Status(context.Context, *pb.StatusRequest) (*pb.StatusResponse, error) {
	rf := s.Srv.Raft()
	term, isLeader := rf.State()
	return &pb.StatusResponse{
		Id: int32(s.ID), Term: int64(term), IsLeader: isLeader,
		LeaderHint: int32(rf.LeaderHint()), AppliedOps: s.Srv.AppliedOps(),
		PersistedBytes: int64(rf.PersistedSize()),
	}, nil
}

// ---------------------------------------------------------------------------
// KV: client side (implements kv.Conn for one replica group)

type KVConn struct{ c *conns }

func NewKVConn(servers []string) *KVConn { return &KVConn{newConns(servers)} }

func (k *KVConn) Close() { k.c.Close() }

func (k *KVConn) Get(ctx context.Context, s int, a *kv.GetArgs) (*kv.GetReply, error) {
	cc, err := k.c.get(s)
	if err != nil {
		return nil, err
	}
	r, err := pb.NewKVClient(cc).Get(ctx, &pb.GetRequest{Key: a.Key, ClientId: a.ClientID, Seq: a.Seq})
	if err != nil {
		return nil, err
	}
	return &kv.GetReply{Err: kv.Err(r.Err), Value: r.Value, LeaderHint: int(r.LeaderHint)}, nil
}

func (k *KVConn) PutAppend(ctx context.Context, s int, a *kv.PutAppendArgs) (*kv.PutAppendReply, error) {
	cc, err := k.c.get(s)
	if err != nil {
		return nil, err
	}
	r, err := pb.NewKVClient(cc).PutAppend(ctx, &pb.PutAppendRequest{
		Key: a.Key, Value: a.Value, Append: a.Append, ClientId: a.ClientID, Seq: a.Seq,
	})
	if err != nil {
		return nil, err
	}
	return &kv.PutAppendReply{Err: kv.Err(r.Err), LeaderHint: int(r.LeaderHint)}, nil
}

// Status asks server s for its Raft status.
func (k *KVConn) Status(ctx context.Context, s int) (*pb.StatusResponse, error) {
	cc, err := k.c.get(s)
	if err != nil {
		return nil, err
	}
	return pb.NewKVClient(cc).Status(ctx, &pb.StatusRequest{})
}

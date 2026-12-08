// Command kvserver runs one replica of one shard group.
//
//	kvserver -config cluster.json -group 0 -id 1 -data ./data
package main

import (
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/RahulAsati123/raftkv/node"
	"github.com/RahulAsati123/raftkv/shard"
)

func main() {
	configPath := flag.String("config", "cluster.json", "cluster layout file")
	group := flag.Int("group", 0, "shard group this replica belongs to")
	id := flag.Int("id", 0, "replica ID within the group (index into its peers list)")
	dataDir := flag.String("data", "data", "directory for Raft state and snapshots")
	listen := flag.String("listen", "", "listen address (default: this replica's address in the config)")
	maxState := flag.Int("max-raft-state", 4<<20, "snapshot when Raft state exceeds this many bytes (-1 disables)")
	flag.Parse()

	cfg, err := shard.LoadConfig(*configPath)
	if err != nil {
		log.Fatal(err)
	}
	n, err := node.Start(node.Options{
		Config: cfg, GroupID: *group, ReplicaID: *id,
		DataDir: *dataDir, Listen: *listen, MaxRaftState: *maxState,
	})
	if err != nil {
		log.Fatal(err)
	}

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	select {
	case s := <-sig:
		log.Printf("received %v, shutting down", s)
		n.Stop()
	case err := <-waitErr(n):
		log.Fatal(err)
	}
}

func waitErr(n *node.Node) <-chan error {
	c := make(chan error, 1)
	go func() { c <- n.Wait() }()
	return c
}

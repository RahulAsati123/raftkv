// Command kvctl is a command-line client.
//
//	kvctl -config cluster.json put name rahul
//	kvctl -config cluster.json get name
//	kvctl -config cluster.json append name " asati"
//	kvctl -config cluster.json status
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/RahulAsati123/raftkv/client"
	"github.com/RahulAsati123/raftkv/shard"
)

func usage() {
	fmt.Fprintln(os.Stderr, "usage: kvctl [-config cluster.json] get KEY | put KEY VALUE | append KEY VALUE | status")
	os.Exit(2)
}

func main() {
	configPath := flag.String("config", "cluster.json", "cluster layout file")
	flag.Usage = usage
	flag.Parse()
	args := flag.Args()
	if len(args) == 0 {
		usage()
	}
	cfg, err := shard.LoadConfig(*configPath)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	cl, err := client.New(cfg)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	defer cl.Close()

	switch {
	case args[0] == "get" && len(args) == 2:
		fmt.Println(cl.Get(args[1]))
	case args[0] == "put" && len(args) == 3:
		cl.Put(args[1], args[2])
		fmt.Println("OK")
	case args[0] == "append" && len(args) == 3:
		cl.Append(args[1], args[2])
		fmt.Println("OK")
	case args[0] == "status" && len(args) == 1:
		status(cfg, cl)
	default:
		usage()
	}
}

func status(cfg *shard.Config, cl *client.Client) {
	fmt.Printf("%-6s %-8s %-22s %-9s %-6s %-12s %s\n", "GROUP", "REPLICA", "ADDRESS", "ROLE", "TERM", "APPLIED OPS", "RAFT STATE")
	for _, g := range cfg.Groups {
		for r, addr := range g.Peers {
			ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
			st, err := cl.Conn(g.ID).Status(ctx, r)
			cancel()
			if err != nil {
				fmt.Printf("%-6d %-8d %-22s %s\n", g.ID, r, addr, "DOWN")
				continue
			}
			role := "follower"
			if st.IsLeader {
				role = "LEADER"
			}
			fmt.Printf("%-6d %-8d %-22s %-9s %-6d %-12d %d bytes\n",
				g.ID, r, addr, role, st.Term, st.AppliedOps, st.PersistedBytes)
		}
	}
}

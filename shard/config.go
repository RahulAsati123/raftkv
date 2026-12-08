package shard

import (
	"encoding/json"
	"fmt"
	"os"
)

// Group is one Raft replica group: a set of servers that each hold a full
// copy of the group's keys.
type Group struct {
	ID    int      `json:"id"`
	Peers []string `json:"peers"` // host:port of each replica, indexed by replica ID
}

// Config is the static cluster layout shared by servers and clients.
//
//	{"groups": [{"id": 0, "peers": ["localhost:7000", "localhost:7001", "localhost:7002"]}]}
type Config struct {
	Groups       []Group `json:"groups"`
	VirtualNodes int     `json:"virtual_nodes,omitempty"`
}

func LoadConfig(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var c Config
	if err := json.Unmarshal(data, &c); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return &c, c.Validate()
}

func (c *Config) Validate() error {
	if len(c.Groups) == 0 {
		return fmt.Errorf("config has no groups")
	}
	seen := map[int]bool{}
	for _, g := range c.Groups {
		if seen[g.ID] {
			return fmt.Errorf("duplicate group id %d", g.ID)
		}
		seen[g.ID] = true
		if len(g.Peers) == 0 {
			return fmt.Errorf("group %d has no peers", g.ID)
		}
	}
	return nil
}

func (c *Config) Group(id int) (Group, bool) {
	for _, g := range c.Groups {
		if g.ID == id {
			return g, true
		}
	}
	return Group{}, false
}

func (c *Config) Ring() *Ring {
	ids := make([]int, len(c.Groups))
	for i, g := range c.Groups {
		ids[i] = g.ID
	}
	return NewRing(ids, c.VirtualNodes)
}

// Package client is the sharded client: it hashes each key to its replica
// group with consistent hashing and sends the request to that group.
package client

import (
	"fmt"

	"github.com/RahulAsati123/raftkv/grpcnet"
	"github.com/RahulAsati123/raftkv/kv"
	"github.com/RahulAsati123/raftkv/shard"
)

// Client runs one operation at a time per group. Create several Clients for
// concurrent load.
type Client struct {
	ring   *shard.Ring
	clerks map[int]*kv.Clerk
	conns  map[int]*grpcnet.KVConn
}

func New(cfg *shard.Config) (*Client, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	c := &Client{ring: cfg.Ring(), clerks: map[int]*kv.Clerk{}, conns: map[int]*grpcnet.KVConn{}}
	for _, g := range cfg.Groups {
		conn := grpcnet.NewKVConn(g.Peers)
		c.conns[g.ID] = conn
		c.clerks[g.ID] = kv.NewClerk(conn, len(g.Peers))
	}
	return c, nil
}

func (c *Client) clerk(key string) *kv.Clerk {
	ck, ok := c.clerks[c.ring.Lookup(key)]
	if !ok {
		panic(fmt.Sprintf("no group for key %q", key))
	}
	return ck
}

// GroupFor reports which replica group stores key.
func (c *Client) GroupFor(key string) int { return c.ring.Lookup(key) }

func (c *Client) Get(key string) string    { return c.clerk(key).Get(key) }
func (c *Client) Put(key, value string)    { c.clerk(key).Put(key, value) }
func (c *Client) Append(key, value string) { c.clerk(key).Append(key, value) }

// Conn exposes the raw connection to a group (used by kvctl status).
func (c *Client) Conn(group int) *grpcnet.KVConn { return c.conns[group] }

func (c *Client) Close() {
	for _, conn := range c.conns {
		conn.Close()
	}
}

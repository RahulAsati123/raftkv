// Package shard maps keys to replica groups with consistent hashing.
//
// Each group is placed on a hash ring at many points ("virtual nodes"); a
// key belongs to the first group point clockwise from the key's hash.
// Virtual nodes spread keys evenly, and adding or removing a group moves only
// about 1/N of the keys, which is what makes rebalancing cheap.
package shard

import (
	"fmt"
	"hash/fnv"
	"sort"
)

// DefaultVirtualNodes is the number of ring points per group.
const DefaultVirtualNodes = 256

type Ring struct {
	points []uint64       // sorted hash points
	owner  map[uint64]int // point -> group ID
	groups []int
}

// NewRing builds a ring over the given group IDs.
func NewRing(groups []int, virtualNodes int) *Ring {
	if virtualNodes <= 0 {
		virtualNodes = DefaultVirtualNodes
	}
	r := &Ring{owner: map[uint64]int{}, groups: append([]int(nil), groups...)}
	for _, g := range groups {
		for v := 0; v < virtualNodes; v++ {
			p := hash64(fmt.Sprintf("group-%d#%d", g, v))
			if _, taken := r.owner[p]; taken {
				continue // astronomically rare collision; skip the point
			}
			r.owner[p] = g
			r.points = append(r.points, p)
		}
	}
	sort.Slice(r.points, func(i, j int) bool { return r.points[i] < r.points[j] })
	return r
}

// Lookup returns the group that owns key.
func (r *Ring) Lookup(key string) int {
	if len(r.points) == 0 {
		return -1
	}
	h := hash64(key)
	i := sort.Search(len(r.points), func(i int) bool { return r.points[i] >= h })
	if i == len(r.points) {
		i = 0 // wrap around
	}
	return r.owner[r.points[i]]
}

func (r *Ring) Groups() []int { return append([]int(nil), r.groups...) }

// hash64 is FNV-1a followed by a 64-bit finalizer (from SplitMix64), which
// spreads nearby inputs like "group-1#7" and "group-1#8" across the ring.
func hash64(s string) uint64 {
	h := fnv.New64a()
	h.Write([]byte(s))
	x := h.Sum64()
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	x ^= x >> 31
	return x
}

package shard

import (
	"encoding/binary"
	"math"
	"testing"
)

func TestLookupIsDeterministic(t *testing.T) {
	r1 := NewRing([]int{0, 1, 2}, 0)
	r2 := NewRing([]int{2, 0, 1}, 0) // order of groups must not matter
	for i := 0; i < 10000; i++ {
		k := keyBytes(i)
		if r1.Lookup(k) != r2.Lookup(k) {
			t.Fatalf("key %d maps differently", i)
		}
	}
}

// TestBalance checks keys spread evenly: with 256 virtual nodes each group
// should get within 15% of its fair share.
func TestBalance(t *testing.T) {
	const groups, keys = 5, 200000
	r := NewRing([]int{0, 1, 2, 3, 4}, 0)
	counts := make([]int, groups)
	for i := 0; i < keys; i++ {
		counts[r.Lookup(keyBytes(i))]++
	}
	fair := float64(keys) / groups
	for g, c := range counts {
		if dev := math.Abs(float64(c)-fair) / fair; dev > 0.15 {
			t.Errorf("group %d has %d keys (%.0f%% off fair share)", g, c, dev*100)
		}
	}
	t.Logf("keys per group: %v", counts)
}

// TestMinimalMovement checks the consistent-hashing property: adding a
// fourth group moves only about a quarter of the keys, and every moved key
// moves to the new group.
func TestMinimalMovement(t *testing.T) {
	const keys = 100000
	before := NewRing([]int{0, 1, 2}, 0)
	after := NewRing([]int{0, 1, 2, 3}, 0)
	moved := 0
	for i := 0; i < keys; i++ {
		k := keyBytes(i)
		a, b := before.Lookup(k), after.Lookup(k)
		if a != b {
			moved++
			if b != 3 {
				t.Fatalf("key %d moved from %d to %d, not to the new group", i, a, b)
			}
		}
	}
	frac := float64(moved) / keys
	if frac < 0.18 || frac > 0.32 {
		t.Fatalf("%.1f%% of keys moved, expected about 25%%", frac*100)
	}
	t.Logf("%.1f%% of keys moved when going from 3 to 4 groups", frac*100)
}

func keyBytes(i int) string {
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], uint64(i))
	return string(b[:])
}

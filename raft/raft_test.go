package raft_test

import (
	"math/rand"
	"sync"
	"testing"
	"time"

	"github.com/RahulAsati123/raftkv/raft"
)

func randCmd() int { return rand.Int() }

// ---------------------------------------------------------------------------
// Leader election

func TestInitialElection(t *testing.T) {
	c := newCluster(t, 3, true, false)
	c.begin("initial election")
	c.checkOneLeader()

	// Terms should settle: with a healthy leader, no new elections happen.
	time.Sleep(50 * time.Millisecond)
	term1 := c.checkTerms()
	if term1 < 1 {
		t.Fatalf("term is %d, expected at least 1", term1)
	}
	time.Sleep(2 * electionTimeout)
	if term2 := c.checkTerms(); term1 != term2 {
		t.Logf("warning: term changed with no failures (%d -> %d)", term1, term2)
	}
	c.checkOneLeader()
	c.end()
}

func TestReElection(t *testing.T) {
	c := newCluster(t, 3, true, false)
	c.begin("re-election")
	leader1 := c.checkOneLeader()

	c.disconnect(leader1) // a new leader must take over
	c.checkOneLeader()

	c.connect(leader1) // the old leader rejoins and must not disrupt the new one
	leader2 := c.checkOneLeader()

	// With no majority there must be no leader.
	c.disconnect(leader2)
	c.disconnect((leader2 + 1) % 3)
	time.Sleep(2 * electionTimeout)
	c.checkNoLeader()

	c.connect((leader2 + 1) % 3) // majority restored
	c.checkOneLeader()

	c.connect(leader2)
	c.checkOneLeader()
	c.end()
}

func TestManyElections(t *testing.T) {
	c := newCluster(t, 7, true, false)
	c.begin("many elections")
	c.checkOneLeader()
	for iter := 0; iter < 10; iter++ {
		// Cut off three random peers; the other four still form a majority.
		i1, i2, i3 := rand.Intn(7), rand.Intn(7), rand.Intn(7)
		c.disconnect(i1)
		c.disconnect(i2)
		c.disconnect(i3)
		c.checkOneLeader()
		c.connect(i1)
		c.connect(i2)
		c.connect(i3)
	}
	c.checkOneLeader()
	c.end()
}

// ---------------------------------------------------------------------------
// Log replication

func TestBasicAgree(t *testing.T) {
	c := newCluster(t, 3, true, false)
	c.begin("basic agreement")
	for index := 1; index <= 3; index++ {
		if nd, _ := c.nCommitted(index); nd > 0 {
			t.Fatal("some peers committed before Start()")
		}
		if got := c.one(index*100, 3, false); got != index {
			t.Fatalf("got index %d, expected %d", got, index)
		}
	}
	c.end()
}

func TestFollowerFailure(t *testing.T) {
	c := newCluster(t, 3, true, false)
	c.begin("progress with one follower down, none with two")
	c.one(101, 3, false)

	leader1 := c.checkOneLeader()
	c.disconnect((leader1 + 1) % 3)
	c.one(102, 2, false)
	time.Sleep(electionTimeout)
	c.one(103, 2, false)

	leader2 := c.checkOneLeader()
	c.disconnect((leader2 + 1) % 3)
	c.disconnect((leader2 + 2) % 3)

	index, _, ok := c.peer(leader2).Start(encodeCmd(104))
	if !ok {
		t.Fatal("leader rejected Start()")
	}
	if index != 4 {
		t.Fatalf("expected index 4, got %d", index)
	}
	time.Sleep(2 * electionTimeout)
	if n, _ := c.nCommitted(index); n > 0 {
		t.Fatalf("%d committed without a majority", n)
	}
	c.end()
}

func TestLeaderFailure(t *testing.T) {
	c := newCluster(t, 3, true, false)
	c.begin("progress after leader failure")
	c.one(101, 3, false)

	leader1 := c.checkOneLeader()
	c.disconnect(leader1)
	c.one(102, 2, false)
	time.Sleep(electionTimeout)
	c.one(103, 2, false)

	leader2 := c.checkOneLeader()
	c.disconnect(leader2)
	for i := 0; i < 3; i++ {
		c.peer(i).Start(encodeCmd(104))
	}
	time.Sleep(2 * electionTimeout)
	if n, _ := c.nCommitted(4); n > 0 {
		t.Fatalf("%d committed with no connected leader", n)
	}
	c.end()
}

func TestFailAgree(t *testing.T) {
	c := newCluster(t, 3, true, false)
	c.begin("agreement after a follower reconnects")
	c.one(101, 3, false)

	leader := c.checkOneLeader()
	c.disconnect((leader + 1) % 3)
	c.one(102, 2, false)
	c.one(103, 2, false)
	time.Sleep(electionTimeout)
	c.one(104, 2, false)
	c.one(105, 2, false)

	c.connect((leader + 1) % 3)
	c.one(106, 3, true)
	time.Sleep(electionTimeout)
	c.one(107, 3, true)
	c.end()
}

func TestFailNoAgree(t *testing.T) {
	c := newCluster(t, 5, true, false)
	c.begin("no agreement if too many followers disconnect")
	c.one(10, 5, false)

	leader := c.checkOneLeader()
	c.disconnect((leader + 1) % 5)
	c.disconnect((leader + 2) % 5)
	c.disconnect((leader + 3) % 5)

	index, _, ok := c.peer(leader).Start(encodeCmd(20))
	if !ok || index != 2 {
		t.Fatalf("expected leader to accept at index 2, got %d %v", index, ok)
	}
	time.Sleep(2 * electionTimeout)
	if n, _ := c.nCommitted(index); n > 0 {
		t.Fatalf("%d committed without a majority", n)
	}

	c.connect((leader + 1) % 5)
	c.connect((leader + 2) % 5)
	c.connect((leader + 3) % 5)

	// The uncommitted index 2 may be overwritten by a new leader.
	leader2 := c.checkOneLeader()
	index2, _, ok2 := c.peer(leader2).Start(encodeCmd(30))
	if !ok2 || index2 < 2 || index2 > 3 {
		t.Fatalf("unexpected index %d", index2)
	}
	c.one(1000, 5, true)
	c.end()
}

func TestConcurrentStarts(t *testing.T) {
	c := newCluster(t, 3, true, false)
	c.begin("concurrent Start()s")
	for try := 0; try < 5; try++ {
		if try > 0 {
			time.Sleep(3 * time.Second) // let things settle
		}
		leader := c.checkOneLeader()
		_, term, ok := c.peer(leader).Start(encodeCmd(1))
		if !ok {
			continue // leader moved on
		}
		var wg sync.WaitGroup
		indexes := make(chan int, 5)
		for i := 0; i < 5; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				idx, t1, ok := c.peer(leader).Start(encodeCmd(100 + i))
				if ok && t1 == term {
					indexes <- idx
				}
			}(i)
		}
		wg.Wait()
		close(indexes)

		changed := false
		for j := 0; j < 3; j++ {
			if t1, _ := c.peer(j).State(); t1 != term {
				changed = true
			}
		}
		if changed {
			continue // term changed: cannot expect all commands to commit
		}

		got := map[int]bool{}
		for idx := range indexes {
			cmd := c.wait(idx, 3, term)
			if cmd == -1 {
				changed = true
				break
			}
			got[cmd] = true
		}
		if changed {
			continue
		}
		for i := 0; i < 5; i++ {
			if !got[100+i] {
				t.Fatalf("command %d missing", 100+i)
			}
		}
		c.end()
		return
	}
	t.Fatal("term changed too often")
}

func TestRejoin(t *testing.T) {
	c := newCluster(t, 3, true, false)
	c.begin("rejoin of a partitioned leader")
	c.one(101, 3, true)

	// The leader is partitioned and accepts entries it can never commit.
	leader1 := c.checkOneLeader()
	c.disconnect(leader1)
	c.peer(leader1).Start(encodeCmd(102))
	c.peer(leader1).Start(encodeCmd(103))
	c.peer(leader1).Start(encodeCmd(104))

	// The new leader commits index 2.
	c.one(103, 2, true)

	leader2 := c.checkOneLeader()
	c.disconnect(leader2)
	c.connect(leader1) // old leader returns; its stale entries must be replaced

	c.one(104, 2, true)

	c.connect(leader2)
	c.one(105, 3, true)
	c.end()
}

// TestBackup checks that a leader quickly brings a follower with a long,
// divergent log back in line (the "fast backup" optimization).
func TestBackup(t *testing.T) {
	c := newCluster(t, 5, true, false)
	c.begin("leader backs up quickly over incorrect follower logs")
	c.one(randCmd(), 5, true)

	// Put the leader and one follower in a minority partition.
	leader1 := c.checkOneLeader()
	c.disconnect((leader1 + 2) % 5)
	c.disconnect((leader1 + 3) % 5)
	c.disconnect((leader1 + 4) % 5)

	// Lots of entries that will never commit.
	for i := 0; i < 50; i++ {
		c.peer(leader1).Start(encodeCmd(randCmd()))
	}
	time.Sleep(electionTimeout / 2)

	c.disconnect((leader1 + 0) % 5)
	c.disconnect((leader1 + 1) % 5)

	// The other partition elects a leader and commits lots of entries.
	c.connect((leader1 + 2) % 5)
	c.connect((leader1 + 3) % 5)
	c.connect((leader1 + 4) % 5)
	for i := 0; i < 50; i++ {
		c.one(randCmd(), 3, true)
	}

	// Now another partitioned leader and one follower.
	leader2 := c.checkOneLeader()
	other := (leader1 + 2) % 5
	if leader2 == other {
		other = (leader2 + 1) % 5
	}
	c.disconnect(other)

	// More entries that will not commit.
	for i := 0; i < 50; i++ {
		c.peer(leader2).Start(encodeCmd(randCmd()))
	}
	time.Sleep(electionTimeout / 2)

	// Bring the original leader back, but not the one above.
	for i := 0; i < 5; i++ {
		c.disconnect(i)
	}
	c.connect((leader1 + 0) % 5)
	c.connect((leader1 + 1) % 5)
	c.connect(other)

	for i := 0; i < 50; i++ {
		c.one(randCmd(), 3, true)
	}

	// Everyone back together.
	for i := 0; i < 5; i++ {
		c.connect(i)
	}
	c.one(randCmd(), 5, true)
	c.end()
}

// TestRPCCount makes sure agreement does not use an excessive number of RPCs
// (for example, one per entry instead of batching).
func TestRPCCount(t *testing.T) {
	c := newCluster(t, 3, true, false)
	c.begin("RPC counts aren't too high")
	c.checkOneLeader()
	total1 := c.net.RPCCount()
	if total1 > 30 || total1 < 1 {
		t.Fatalf("too many or too few RPCs (%d) to elect initial leader", total1)
	}

	var total2 int64
	success := false
	for try := 0; try < 5 && !success; try++ {
		if try > 0 {
			time.Sleep(3 * time.Second)
		}
		leader := c.checkOneLeader()
		total1 = c.net.RPCCount()
		const iters = 10
		starti, term, ok := c.peer(leader).Start(encodeCmd(1))
		if !ok {
			continue
		}
		cmds := []int{}
		termChanged := false
		for i := 1; i < iters+2; i++ {
			x := randCmd()
			cmds = append(cmds, x)
			index1, term1, ok := c.peer(leader).Start(encodeCmd(x))
			if term1 != term || !ok {
				termChanged = true
				break
			}
			if starti+i != index1 {
				t.Fatal("Start() failed")
			}
		}
		if termChanged {
			continue
		}
		for i := 1; i < iters+1; i++ {
			cmd := c.wait(starti+i, 3, term)
			if cmd != cmds[i-1] {
				if cmd == -1 {
					termChanged = true
					break
				}
				t.Fatalf("wrong value %v committed for index %v; expected %v", cmd, starti+i, cmds)
			}
		}
		if termChanged {
			continue
		}
		total2 = c.net.RPCCount()
		if total2-total1 > (iters+1+3)*3 {
			t.Fatalf("too many RPCs (%d) for %d entries", total2-total1, iters)
		}
		success = true
	}
	if !success {
		t.Fatal("term changed too often")
	}

	// Idle: only heartbeats.
	time.Sleep(electionTimeout)
	total3 := c.net.RPCCount()
	if total3-total2 > 3*20 {
		t.Fatalf("too many RPCs (%d) for 1 second of idleness", total3-total2)
	}
	c.end()
}

// ---------------------------------------------------------------------------
// Persistence: peers crash and restart from storage

func TestPersist1(t *testing.T) {
	c := newCluster(t, 3, true, false)
	c.begin("basic persistence")
	c.one(11, 3, true)

	for i := 0; i < 3; i++ { // crash and restart everyone
		c.startPeer(i)
	}
	for i := 0; i < 3; i++ {
		c.connect(i)
	}
	c.one(12, 3, true)

	leader1 := c.checkOneLeader()
	c.startPeer(leader1)
	c.connect(leader1)
	c.one(13, 3, true)

	leader2 := c.checkOneLeader()
	c.disconnect(leader2)
	c.one(14, 2, true)
	c.startPeer(leader2)
	c.connect(leader2)
	c.wait(4, 3, -1) // the restarted peer must catch up

	i3 := (c.checkOneLeader() + 1) % 3
	c.disconnect(i3)
	c.one(15, 2, true)
	c.startPeer(i3)
	c.connect(i3)
	c.one(16, 3, true)
	c.end()
}

func TestPersist2(t *testing.T) {
	c := newCluster(t, 5, true, false)
	c.begin("more persistence")
	index := 1
	for iters := 0; iters < 5; iters++ {
		c.one(10+index, 5, true)
		index++

		leader1 := c.checkOneLeader()
		c.disconnect((leader1 + 1) % 5)
		c.disconnect((leader1 + 2) % 5)
		c.one(10+index, 3, true)
		index++

		c.disconnect((leader1 + 0) % 5)
		c.disconnect((leader1 + 3) % 5)
		c.disconnect((leader1 + 4) % 5)

		c.startPeer((leader1 + 1) % 5)
		c.startPeer((leader1 + 2) % 5)
		c.connect((leader1 + 1) % 5)
		c.connect((leader1 + 2) % 5)
		time.Sleep(electionTimeout)

		c.startPeer((leader1 + 3) % 5)
		c.connect((leader1 + 3) % 5)
		c.one(10+index, 3, true)
		index++

		c.connect((leader1 + 4) % 5)
		c.connect((leader1 + 0) % 5)
	}
	c.one(1000, 5, true)
	c.end()
}

func TestPersist3(t *testing.T) {
	c := newCluster(t, 3, true, false)
	c.begin("partitioned leader and one follower crash, leader restarts")
	c.one(101, 3, true)

	leader := c.checkOneLeader()
	c.disconnect((leader + 2) % 3)
	c.one(102, 2, true)

	c.crash((leader + 0) % 3)
	c.crash((leader + 1) % 3)
	c.connect((leader + 2) % 3)
	c.startPeer((leader + 0) % 3)
	c.connect((leader + 0) % 3)
	c.one(103, 2, true)

	c.startPeer((leader + 1) % 3)
	c.connect((leader + 1) % 3)
	c.one(104, 3, true)
	c.end()
}

// TestFigure8 exercises the scenario in Figure 8 of the Raft paper, where a
// leader must not count replicas of an entry from an earlier term as
// committed.
func TestFigure8(t *testing.T) {
	c := newCluster(t, 5, true, false)
	c.begin("Figure 8")
	c.one(randCmd(), 1, true)

	nup := 5
	for iters := 0; iters < 600; iters++ {
		leader := -1
		for i := 0; i < 5; i++ {
			if rf := c.peer(i); rf != nil {
				if _, _, ok := rf.Start(encodeCmd(randCmd())); ok {
					leader = i
				}
			}
		}
		if rand.Intn(1000) < 100 {
			time.Sleep(time.Duration(rand.Intn(int(electionTimeout/time.Millisecond)/2)) * time.Millisecond)
		} else {
			time.Sleep(time.Duration(rand.Intn(13)) * time.Millisecond)
		}
		if leader != -1 {
			c.crash(leader)
			nup--
		}
		if nup < 3 {
			s := rand.Intn(5)
			if c.peer(s) == nil {
				c.startPeer(s)
				c.connect(s)
				nup++
			}
		}
	}
	for i := 0; i < 5; i++ {
		if c.peer(i) == nil {
			c.startPeer(i)
			c.connect(i)
		}
	}
	c.one(randCmd(), 5, true)
	c.end()
}

func TestUnreliableAgree(t *testing.T) {
	c := newCluster(t, 5, false, false)
	c.begin("agreement over an unreliable network")
	var wg sync.WaitGroup
	for iters := 1; iters < 50; iters++ {
		for j := 0; j < 4; j++ {
			wg.Add(1)
			go func(iters, j int) {
				defer wg.Done()
				c.one(100*iters+j, 1, true)
			}(iters, j)
		}
		c.one(iters, 1, true)
	}
	c.net.SetReliable(true)
	wg.Wait()
	c.one(100, 5, true)
	c.end()
}

func TestFigure8Unreliable(t *testing.T) {
	c := newCluster(t, 5, false, false)
	c.begin("Figure 8 over an unreliable network")
	c.one(randCmd()%10000, 1, true)

	nup := 5
	for iters := 0; iters < 1000; iters++ {
		if iters == 200 {
			c.net.SetLongReordering(true)
		}
		leader := -1
		for i := 0; i < 5; i++ {
			if _, _, ok := c.peer(i).Start(encodeCmd(randCmd() % 10000)); ok && c.isConnected(i) {
				leader = i
			}
		}
		if rand.Intn(1000) < 100 {
			time.Sleep(time.Duration(rand.Intn(int(electionTimeout/time.Millisecond)/2)) * time.Millisecond)
		} else {
			time.Sleep(time.Duration(rand.Intn(13)) * time.Millisecond)
		}
		if leader != -1 && rand.Intn(1000) < int(electionTimeout/time.Millisecond)/2 {
			c.disconnect(leader)
			nup--
		}
		if nup < 3 {
			s := rand.Intn(5)
			if !c.isConnected(s) {
				c.connect(s)
				nup++
			}
		}
	}
	for i := 0; i < 5; i++ {
		c.connect(i)
	}
	c.one(randCmd()%10000, 5, true)
	c.end()
}

// churn randomly crashes, restarts and partitions peers while clients keep
// submitting commands, then checks every command any client saw committed is
// in the final agreed log.
func churn(t *testing.T, unreliable bool) {
	c := newCluster(t, 5, !unreliable, false)
	c.begin("churn")

	var stop sync.WaitGroup
	done := make(chan struct{})
	results := make(chan []int, 3)
	client := func(me int) {
		defer stop.Done()
		var vals []int
		defer func() { results <- vals }()
		for {
			select {
			case <-done:
				return
			default:
			}
			x := rand.Int()
			index, ok := -1, false
			for i := 0; i < 5; i++ {
				if rf := c.peer(i); rf != nil {
					if idx, _, ok1 := rf.Start(encodeCmd(x)); ok1 {
						index, ok = idx, true
					}
				}
			}
			if ok {
				// Wait a while; the entry may or may not commit.
				for _, to := range []int{10, 20, 50, 100, 200} {
					if nd, cmd := c.nCommitted(index); nd > 0 {
						if cmd == x {
							vals = append(vals, x)
						}
						break
					}
					time.Sleep(time.Duration(to) * time.Millisecond)
				}
			} else {
				time.Sleep(time.Duration(79+me*17) * time.Millisecond)
			}
		}
	}
	for i := 0; i < 3; i++ {
		stop.Add(1)
		go client(i)
	}

	for iters := 0; iters < 20; iters++ {
		if rand.Intn(1000) < 200 {
			c.disconnect(rand.Intn(5))
		}
		if rand.Intn(1000) < 500 {
			i := rand.Intn(5)
			if c.peer(i) == nil {
				c.startPeer(i)
			}
			c.connect(i)
		}
		if rand.Intn(1000) < 200 {
			if i := rand.Intn(5); c.peer(i) != nil {
				c.crash(i)
			}
		}
		// Keep crashes rarer than elections, or nothing ever commits.
		time.Sleep(electionTimeout * 7 / 10)
	}
	time.Sleep(electionTimeout)
	c.net.SetReliable(true)
	for i := 0; i < 5; i++ {
		if c.peer(i) == nil {
			c.startPeer(i)
		}
		c.connect(i)
	}
	close(done)
	stop.Wait()
	close(results)

	time.Sleep(electionTimeout)
	last := c.one(rand.Int(), 5, true)

	really := map[int]bool{}
	for index := 1; index <= last; index++ {
		v := c.wait(index, 5, -1)
		really[v] = true
	}
	for vals := range results {
		for _, v := range vals {
			if !really[v] {
				t.Fatalf("committed value %d missing from the final log", v)
			}
		}
	}
	c.end()
}

func TestReliableChurn(t *testing.T)   { churn(t, false) }
func TestUnreliableChurn(t *testing.T) { churn(t, true) }

// ---------------------------------------------------------------------------
// Snapshots and log compaction

const maxLogSize = 2000

// snapCommon commits batches of entries while a follower is disconnected or
// crashed, so it can only catch up through InstallSnapshot.
func snapCommon(t *testing.T, desc string, disconnect, reliable, crash bool) {
	iters := 30
	c := newCluster(t, 3, reliable, true)
	c.begin(desc)
	c.one(randCmd(), 3, true)
	leader1 := c.checkOneLeader()

	for i := 0; i < iters; i++ {
		victim := (leader1 + 1) % 3
		sender := leader1
		if i%3 == 1 {
			sender = (leader1 + 1) % 3
			victim = leader1
		}
		if disconnect {
			c.disconnect(victim)
			c.one(randCmd(), 2, true)
		}
		if crash {
			c.crash(victim)
			c.one(randCmd(), 2, true)
		}

		// Enough entries for the others to snapshot past the victim.
		nn := snapshotEvery/2 + rand.Intn(snapshotEvery)
		for j := 0; j < nn; j++ {
			c.peer(sender).Start(encodeCmd(randCmd()))
		}
		if !disconnect && !crash {
			c.one(randCmd(), 3, true)
		} else {
			c.one(randCmd(), 2, true)
		}

		for k := 0; k < 3; k++ {
			if rf := c.peer(k); rf != nil && rf.PersistedSize() >= maxLogSize {
				t.Fatalf("log not trimmed: %d bytes", rf.PersistedSize())
			}
		}
		if disconnect {
			c.connect(victim) // catches up via InstallSnapshot
			c.one(randCmd(), 3, true)
			leader1 = c.checkOneLeader()
		}
		if crash {
			c.startPeer(victim)
			c.connect(victim)
			c.one(randCmd(), 3, true)
			leader1 = c.checkOneLeader()
		}
	}
	c.end()
}

func TestSnapshotBasic(t *testing.T) {
	snapCommon(t, "snapshots basic", false, true, false)
}

func TestSnapshotInstall(t *testing.T) {
	snapCommon(t, "install snapshots (disconnect)", true, true, false)
}

func TestSnapshotInstallUnreliable(t *testing.T) {
	snapCommon(t, "install snapshots (disconnect, unreliable)", true, false, false)
}

func TestSnapshotInstallCrash(t *testing.T) {
	snapCommon(t, "install snapshots (crash)", false, true, true)
}

func TestSnapshotInstallUnCrash(t *testing.T) {
	snapCommon(t, "install snapshots (unreliable + crash)", false, false, true)
}

// TestSnapshotAllCrash crashes every peer at once; they must restart from
// their snapshots and keep going.
func TestSnapshotAllCrash(t *testing.T) {
	c := newCluster(t, 3, false, true)
	c.begin("crash and restart all peers")
	c.one(randCmd(), 3, true)

	for i := 0; i < 5; i++ {
		nn := snapshotEvery/2 + rand.Intn(snapshotEvery)
		for j := 0; j < nn; j++ {
			c.one(randCmd(), 3, true)
		}
		index1 := c.one(randCmd(), 3, true)

		for p := 0; p < 3; p++ {
			c.crash(p)
		}
		for p := 0; p < 3; p++ {
			c.startPeer(p)
			c.connect(p)
		}
		if index2 := c.one(randCmd(), 3, true); index2 < index1+1 {
			t.Fatalf("index decreased from %d to %d", index1, index2)
		}
	}
	c.end()
}

// TestSnapshotInit restarts peers right after snapshotting, checking that
// the snapshot is restored before any new entries are applied.
func TestSnapshotInit(t *testing.T) {
	c := newCluster(t, 3, false, true)
	c.begin("snapshot initialization after crash")
	c.one(randCmd(), 3, true)

	for i := 0; i < snapshotEvery+1; i++ { // enough to force a snapshot
		c.one(randCmd(), 3, true)
	}
	for p := 0; p < 3; p++ {
		c.crash(p)
	}
	for p := 0; p < 3; p++ {
		c.startPeer(p)
		c.connect(p)
	}
	c.one(randCmd(), 3, true) // a single op, to trigger an entry at the start of the log

	for p := 0; p < 3; p++ {
		c.crash(p)
	}
	for p := 0; p < 3; p++ {
		c.startPeer(p)
		c.connect(p)
	}
	c.one(randCmd(), 3, true)
	c.end()
}

// ---------------------------------------------------------------------------
// Storage

func TestFileStorageRoundTrip(t *testing.T) {
	dir := t.TempDir()
	s, err := raft.OpenFileStorage(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.SaveState([]byte("state-1"), []byte("snap-1")); err != nil {
		t.Fatal(err)
	}
	if err := s.SaveState([]byte("state-2"), nil); err != nil { // keeps snap-1
		t.Fatal(err)
	}
	s2, err := raft.OpenFileStorage(dir)
	if err != nil {
		t.Fatal(err)
	}
	st, _ := s2.ReadState()
	sn, _ := s2.ReadSnapshot()
	if string(st) != "state-2" || string(sn) != "snap-1" {
		t.Fatalf("got %q / %q", st, sn)
	}
}

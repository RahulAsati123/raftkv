# raftkv

A sharded, fault-tolerant key-value store in Go. Each shard is replicated across
servers with the **Raft** consensus algorithm, keys are spread over shards with
**consistent hashing**, and servers talk over **gRPC**. Every operation is
**linearizable**, which is checked with the Porcupine linearizability checker
under crashes, network partitions and message loss.

```
                    ┌──────────────── client (kvctl, kvbench, client pkg) ─────────────┐
                    │  key ──hash──▶ consistent-hash ring ──▶ shard group ──▶ leader   │
                    └───────────────┬──────────────────────┬───────────────────┬───────┘
                               gRPC │                      │                   │
            ┌───────────────────────▼──┐   ┌───────────────▼──────┐   ┌────────▼─────────────┐
            │ group 0                  │   │ group 1              │   │ group 2              │
            │  replica 0  (leader)     │   │  replica 0           │   │  ...                 │
            │  replica 1 ◀─ Raft RPCs ─┤   │  replica 1 (leader)  │   │                      │
            │  replica 2               │   │  replica 2           │   │                      │
            └──────────────────────────┘   └──────────────────────┘   └──────────────────────┘

  one replica:  gRPC server ─▶ kv.Server (state machine, dedup) ─▶ raft.Raft ─▶ WAL + snapshot on disk
```

## Live demo

**[rahulasati123.github.io/raftkv](https://rahulasati123.github.io/raftkv/)**: a five-server cluster running in your
browser. It is the real `raft` and `kv` packages compiled to WebAssembly, on the simulated network from the
tests, with timings slowed about 10x so you can watch. Crash servers, partition the network, turn on message
loss, and write keys while it happens.

[![raftkv demo: the old leader S3 is cut off in a minority with uncommitted entries, while S2 leads the majority and commits](docs/demo.png)](https://rahulasati123.github.io/raftkv/)

*Above: the leader S3 was partitioned with S4. S3 still thinks it leads (term 1) and accepts writes it can
never commit (dashed). The other three elected S2 for term 2, which committed `color=blue`.*

## Features

- **Raft from scratch** (`raft/`): leader election, log replication with the
  fast-backup optimization, persistence, log compaction with snapshots and
  `InstallSnapshot`. Transport- and storage-agnostic.
- **Write-ahead log** (`raft/wal.go`, `raft/storage.go`): append-only records
  with CRC32 checksums, one fsync per batch (group commit), torn-write recovery,
  atomic snapshot files and automatic log compaction.
- **Group commit on the leader** (Raft paper §10.2.1): the leader replicates an
  entry while it is still being written to its own disk, and counts itself
  toward the majority only once the write is durable.
- **Linearizable key-value service** (`kv/`): Get, Put and Append all go through
  the Raft log. Clients tag requests with (client ID, sequence number) so a
  retried write is applied **exactly once**.
- **Sharding** (`shard/`): consistent-hash ring with 256 virtual nodes per group.
  Adding a fourth group moves about 25% of keys (the ideal), all to the new group.
  Servers reject keys that belong to another group.
- **gRPC transport** (`proto/`, `grpcnet/`) for both peer and client traffic.
- **Tools**: `kvserver`, `kvctl` (get/put/append/status), `kvbench` (throughput,
  latency percentiles, lost-write verification), and scripts for a local
  multi-process cluster and `kill -9` chaos testing.

## Quick start

Requires Go 1.24+.

```bash
scripts/cluster.sh start 3 3        # 3 shard groups x 3 replicas, 9 processes
bin/kvctl -config cluster.json put name rahul
bin/kvctl -config cluster.json append name " asati"
bin/kvctl -config cluster.json get name
bin/kvctl -config cluster.json status
scripts/cluster.sh stop
```

`status` shows each replica's role, term and applied operations:

```
GROUP  REPLICA  ADDRESS                ROLE      TERM   APPLIED OPS  RAFT STATE
0      0        127.0.0.1:7000         follower  1      0            163 bytes
0      1        127.0.0.1:7001         follower  1      0            163 bytes
0      2        127.0.0.1:7002         LEADER    1      0            163 bytes
1      0        127.0.0.1:7003         follower  1      2            283 bytes
...
```

Run the browser demo locally:

```bash
scripts/build-demo.sh
python3 -m http.server -d demo/site 8080     # then open http://localhost:8080
```

## Testing

```bash
go test ./...                 # everything (about 10 minutes; most of it is fault injection)
go test -race ./raft ./kv     # with the race detector
go test ./raft -run Figure8   # one scenario
```

Tests run on `internal/simnet`, an in-memory network that serializes every
message (so servers share no memory) and can **drop, delay, reorder and
partition** traffic. Servers are crashed and restarted from their saved state.

| Suite | What it checks |
|---|---|
| `raft/` | Elections, re-election after leader loss, no leader without a majority, agreement despite failures, fast backup over long divergent logs, RPC counts, persistence across crashes, the Figure 8 scenario from the Raft paper (reliable and unreliable), random churn, snapshots and `InstallSnapshot` under crashes and message loss. A checker verifies after every applied entry that **no two servers ever apply different commands at the same index**. |
| `raft/storage_test.go` | WAL replay, truncation, torn-write recovery, corruption detection, compaction, crash between snapshot save and log record. |
| `kv/` | Concurrent clients under crashes, partitions, unreliable networks and snapshots. Every operation's start/end time is recorded and the whole history is checked with **Porcupine**; per-client appends are checked for exactly-once, in-order application. Also checks a leader isolated in a minority cannot complete writes. |
| `node/` | End to end over real gRPC and disk: two shard groups, leader crashes, full-cluster restart from disk. |
| `shard/` | Even key spread and minimal key movement when groups are added. |

## Benchmarks

Local cluster of 3 shard groups x 3 replicas (9 processes) on a 4-vCPU cloud VM,
every write fsynced, 64-byte values, 50% reads. Numbers from one machine with
everything on localhost; treat them as relative, not absolute.

| Run | Throughput | p50 | p95 | p99 |
|---|---|---|---|---|
| 64 clients, healthy cluster | 8,970 ops/s | 4.9 ms | 12.1 ms | 21.6 ms |
| 32 clients, a random replica `kill -9`ed every 3 s (17 kills) | 5,540 ops/s | 3.7 ms | 11.2 ms | 19.1 ms |

In the chaos run, `kvbench -verify` checked afterwards that **all 82,874
acknowledged writes were present exactly once and in order**: none lost, none
duplicated.

```bash
scripts/cluster.sh start 3 3
bin/kvbench -config cluster.json -clients 64 -duration 30s
scripts/chaos.sh 50 3 2 & bin/kvbench -config cluster.json -clients 32 -duration 60s -verify
```

**What moved the numbers.** The first version rewrote the whole Raft state to
one file on every change: 1,100 ops/s with a 920 ms p99. Replacing it with the
append-only WAL plus group commit gave 8x the throughput and a 43x lower p99.

## Design notes

**Why reads go through the log.** A leader that has been partitioned away still
believes it is the leader until it hears a higher term. If it answered reads
from local state it could return stale data. Sending reads through the log
means a read completes only if a majority still accepts this leader. (Raft's
ReadIndex or leases would make reads cheaper; see below.)

**Exactly-once writes.** A client retries until it hears success, so a write
can be committed twice (for example, the leader commits it, then crashes before
replying). Each server remembers the highest sequence number applied per
client and skips duplicates. This table is part of the snapshot, so duplicate
detection survives restarts.

**One ordered queue for all disk writes.** Every change to term, vote or log
becomes a WAL record queued under Raft's lock, so queue order is exactly the
order the changes happened. A single writer goroutine flushes the queue with
one fsync. This gives group commit for free and makes it impossible for an
older write to land after a newer one. RPC handlers wait for their records
before replying; the writer never takes Raft's lock, so that wait cannot
deadlock.

**Client retry bug found by testing.** A leader cut off in a minority still
thinks it is the leader, and its followers keep pointing clients back to it.
The first version of the client followed those hints forever. The fix: ignore
a leader hint that points to a server that already failed during the current
request.

## Limitations and possible extensions

- Shard groups are static: adding a group needs a restart and does not move data.
  Live shard migration (as in MIT 6.5840 lab 5) is the natural next step.
- Membership changes within a group (joint consensus) are not implemented.
- Reads go through the log; ReadIndex or leader leases would cut read latency.
- No authentication or TLS on gRPC.

## Layout

```
raft/            consensus, WAL storage, snapshots
kv/              replicated key-value state machine and client (Clerk)
shard/           consistent-hash ring and cluster config
grpcnet/, proto/ gRPC services and conversions
node/            wires one replica together
client/          sharded client
internal/simnet/ simulated network for tests
cmd/             kvserver, kvctl, kvbench
scripts/         local cluster and chaos testing
```

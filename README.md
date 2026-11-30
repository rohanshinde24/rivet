# Rivet

Rivet is a replicated key-value store written in Go. Three nodes use a custom
Raft implementation to agree on writes, recover after crashes, and bring lagging
replicas back into sync. The project focuses on explicit consistency and
durability guarantees, tested through fault simulation and real networked runs.

The current implementation has one shard with three fixed voters. Sharding,
a replicated metadata control plane, and placement-aware routing are planned.

## How it works

PUT and DELETE return success after a majority has persisted the command and the
serving node has applied it. Each GET commits an empty entry in the leader's
current term, waits for local application, and then reads the value. This gives
reads a quorum barrier without relying on clocks or leases. It also means reads
pay for log replication and disk synchronization. ReadIndex is a planned
optimization.

The Raft core is deterministic: it performs no I/O, reads no clock, and starts
no goroutines. A node driver handles disk writes, gRPC messages, timers, and
application of committed entries. It persists each batch's term, vote, and log
changes before sending dependent messages.

Snapshots include both KV data and client retry state. Compaction replaces the
recovery file atomically with the snapshot, durable term/vote, and remaining log
suffix. A follower that falls behind the compacted prefix receives a snapshot
before resuming log replication. Pre-vote limits term inflation during
partitions, and a leader steps down after an election window without quorum
responses.

| Package | Responsibility |
|---|---|
| `internal/raft` | Elections, replication, quorum commits, snapshot protocol, and deterministic fault simulation |
| `internal/raftdisk` | Transactional Raft WAL, atomic compaction, and recovery |
| `internal/storage` | KV/session state machine and the standalone durable engine |
| `internal/node` | Replica event loop, transport, committed application, and checkpoints |
| `api/rivet/v1` | Protobuf definitions and generated gRPC interfaces |
| `client` | Deadline-bounded routing and retries that preserve write identity |
| `cmd` | Node, client, and benchmark executables |

## Run a local cluster

Requires Go 1.27. Generated Protobuf sources are included; `protoc` is only
needed when changing the API. Build the tools:

```bash
go build -o bin/rivet-node ./cmd/rivet-node
go build -o bin/rivet-client ./cmd/rivet-client
go build -o bin/rivet-bench ./cmd/rivet-bench
```

Run each replica in a separate terminal:

```bash
./bin/rivet-node -id 1 -data-dir ./data/node-1
./bin/rivet-node -id 2 -data-dir ./data/node-2
./bin/rivet-node -id 3 -data-dir ./data/node-3
```

The default peer addresses are `127.0.0.1:7101`, `127.0.0.1:7102`, and
`127.0.0.1:7103`. Try a write and read from another terminal:

```bash
./bin/rivet-client put greeting hello
./bin/rivet-client get greeting
./bin/rivet-client status
./bin/rivet-client delete greeting
```

For separate machines, pass the same `-cluster` name and `-peers` mapping to
each node, for example `-peers '1=HOST1:7101,2=HOST2:7102,3=HOST3:7103'`.
A data directory is bound to its node ID, cluster name, and peer addresses.
Changing them requires an explicit migration. Use trusted networks: transport
is plaintext gRPC without authentication.

### Retry a write

The CLI prints the client ID and sequence before sending a write. If the outcome
is uncertain, retry with the same identity and content:

```bash
./bin/rivet-client -client-id 01000000000000000000000000000000 -sequence 1 put greeting hello
```

A session issues writes serially, increasing its sequence by one for each new
write. Replicas retain the latest result per session and reject older sequences
or conflicting reuse. They never silently evict sessions. The CLI creates a new
session when no ID is supplied; reuse an explicit ID for longer workloads.

## Tests

```bash
go test ./... -count=1 -timeout 5m
go test -race -short ./... -timeout 5m
go vet ./...
RIVET_RAFT_SEEDS=10000 go test ./internal/raft -run TestRandomizedSchedules -count=1 -timeout 5m
RIVET_RAFT_IMPROVED=1 RIVET_RAFT_SEEDS=10000 go test ./internal/raft -run TestRandomizedSchedules -count=1 -timeout 5m
```

The deterministic simulator checks Raft safety invariants under seeded crashes,
partitions, message loss, duplication, and reordering. Nightly CI runs 10,000
schedules for each election configuration: the original protocol and the
pre-vote/check-quorum variant.

Separate integration tests use real TCP/gRPC connections and independent data
directories. They cover leader failure, minority read/write refusal, full-cluster
restart, retry recognition, and snapshot catch-up after compaction. Subprocess
tests kill replicas abruptly and check that acknowledged writes survive.
Publication-failure tests check recovery from either complete file generation.

An exhaustive per-key checker validates bounded concurrent client histories
against the KV model using invocation order, response order, and returned
values. These end-to-end histories are separate from the 10,000-schedule Raft
campaign. Passing the tested executions provides evidence, not a formal proof.

## Benchmarks

```bash
python3 scripts/benchmark_local.py --operations 1000 --trials 3
```

The script starts three separate node processes, runs write-only, mixed, and
read-only workloads, measures crash/restart recovery, and removes its temporary
processes and data. The JSON report includes throughput, p50/p95/p99 latency,
host details, workload settings, and source hashes. Reports are written under
ignored `bench-results/`.

A local run with four clients, 256-byte values, and three trials per workload
produced the following medians. Latency columns are medians of trial percentiles.
These are exploratory same-host measurements using local disks and loopback
networking; host activity was not controlled throughout the run.

| Workload | Operations/s | p50 | p99 |
|---|---:|---:|---:|
| PUT only | 169.9 | 22.06 ms | 42.01 ms |
| 50% PUT / 50% GET | 149.5 | 23.51 ms | 64.72 ms |
| GET only | 175.5 | 21.09 ms | 55.67 ms |

One crash/recovery exercise observed 1.02 seconds from leader termination to a
successful routed read and 1.39 seconds from full-cluster restart to a successful
read. These single observations are not recovery percentiles or service targets.

For an existing cluster, run `rivet-bench -nodes ADDRESS1,ADDRESS2,ADDRESS3`.

## Limits and next steps

- One shard, exactly three fixed voters, and static peer addresses.
- Keys up to 1 KiB, values up to 1 MiB, and 10,000 retained client sessions by default.
- Bounded request queues and at most 256 pending or uncommitted proposals.
- Per replica: up to 100,000 retained suffix entries, 128 MiB of retained entry
  data/overhead, and a 512 MiB WAL. Compaction removes the included prefix and
  reclaims WAL space. A storage limit faults the replica rather than discarding
  required history.
- Snapshots are limited to 128 MiB and transfer in one bounded unary RPC.
  Chunked, resumable transfer remains future work.
- Checkpoint publication runs synchronously in the owner loop, so large
  snapshots can pause foreground operations.
- TLS, authentication, dynamic membership, sharding, and control-plane placement
  are not implemented. The failure model assumes non-Byzantine participants.

Upgrade all three test nodes together. Older binaries cannot read the compacted
recovery format; this version can read existing uncompacted files. Status reports
include `first_log_index` and `snapshots_installed` for diagnosing catch-up.

To regenerate the API, use `protoc-gen-go v1.36.12` and
`protoc-gen-go-grpc v1.6.2` with:

```bash
protoc --go_out=. --go_opt=module=github.com/rohanshinde24/rivet \
  --go-grpc_out=. --go-grpc_opt=module=github.com/rohanshinde24/rivet \
  api/rivet/v1/rivet.proto
```

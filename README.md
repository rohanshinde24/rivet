# Rivet

Rivet is a replicated key-value store written in Go. Three nodes use a custom
Raft implementation to agree on writes, recover after crashes, and bring lagging
replicas back into sync. The project focuses on explicit consistency and
durability guarantees, tested through fault simulation and real networked runs.

The current implementation has one shard with three fixed voters. Sharding,
a replicated metadata control plane, and placement-aware routing are planned.

## Architecture and request flow

One cluster contains three copies of the same shard. The leader coordinates
requests; either follower can replace it after an election. Each process owns
its data directory and runs the same Raft core and KV state machine.

```mermaid
flowchart TB
    app["Application or CLI"] --> sdk["Rivet client<br/>routing, deadlines and write IDs"]
    sdk -->|"GET / PUT / DELETE over gRPC"| n1

    subgraph group["One shard · three fixed voters · quorum = two"]
        subgraph leader["Node 1 · current leader"]
            n1["Raft core + node driver<br/>KV state + retry sessions"]
            n1 -->|"sync before dependent sends"| d1[("Node 1 data directory<br/>WAL + snapshot + log suffix")]
        end
        subgraph follower2["Node 2 · follower"]
            n2["Raft core + node driver<br/>KV state + retry sessions"]
            n2 -->|"sync before acknowledgement"| d2[("Node 2 data directory<br/>WAL + snapshot + log suffix")]
        end
        subgraph follower3["Node 3 · follower"]
            n3["Raft core + node driver<br/>KV state + retry sessions"]
            n3 -->|"sync before acknowledgement"| d3[("Node 3 data directory<br/>WAL + snapshot + log suffix")]
        end
        n1 <-->|"Raft messages<br/>over gRPC"| n2
        n1 <-->|"Raft messages<br/>over gRPC"| n3
    end

    classDef client fill:#e8f0fe,stroke:#345b99,color:#142c50
    classDef replica fill:#e7f5ee,stroke:#337757,color:#173e2a
    classDef durable fill:#fff2d6,stroke:#9c742b,color:#513900
    class app,sdk client
    class n1,n2,n3 replica
    class d1,d2,d3 durable
    style group fill:#f8fafc,stroke:#94a3b8,color:#0f172a
    style leader fill:#ffffff,stroke:#337757,color:#173e2a
    style follower2 fill:#ffffff,stroke:#94a3b8,color:#0f172a
    style follower3 fill:#ffffff,stroke:#94a3b8,color:#0f172a
```

The client can contact any configured node. A follower returns a leader hint;
the client retries within its deadline. The roles above are examples, not fixed
assignments. Each driver has one event-loop owner. Blue boxes are clients, green
boxes are replica processes with applied state in memory, and gold cylinders
hold durable files.

### When a request succeeds

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant L as Leader
    participant D as Leader disk
    participant F as Follower
    participant FD as Follower disk
    participant K as Leader KV state

    C->>L: PUT / DELETE, or GET(key)
    Note over L: A write proposes its command.<br/>A GET proposes an empty read barrier.
    L->>D: Append Raft entry and sync
    D-->>L: Durable
    L->>F: AppendEntries over gRPC
    F->>FD: Persist entries and term/vote changes, then sync
    FD-->>F: Durable
    F-->>L: Raft append acknowledgement
    Note over L,F: Leader + one follower form a quorum.<br/>The third replica receives replication too.<br/>Its reply is not required for this commit.
    L->>L: Advance commit index
    L->>F: Announce commit index
    Note over F: Apply committed entries locally.
    L->>K: Apply committed entries in order
    alt PUT or DELETE
        K-->>L: Mutation or retained retry result
        L-->>C: Write result
    else GET
        Note over K: Wait until the read barrier is applied.
        L->>K: Read key
        K-->>L: Value or not found
        L-->>C: Read result
    end
```

A transport receipt only means a peer accepted a message into its queue. The
Raft acknowledgement shown above is a separate protocol message sent after
persistence. If the leader loses quorum, it cannot complete either operation.
A timed-out write can still commit; retry it using the same identity.

### Catch-up after compaction

```mermaid
sequenceDiagram
    participant L as Leader
    participant F as Lagging follower
    participant D as Follower disk
    participant K as Follower KV state
    Note over L: Committed prefix has been compacted.<br/>A snapshot includes KV data and retry sessions.
    L->>F: InstallSnapshot(index, term, checkpoint)
    F->>F: Validate checkpoint and included boundary
    F->>D: Atomically publish snapshot, hard state and matching suffix
    D-->>F: File and directory synced
    F->>K: Restore KV data and retry sessions
    F-->>L: Raft acknowledgement of installed boundary
    L->>F: Replicate entries after snapshot
    Note over F,K: Continue ordered application as commits arrive.
```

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
go test ./internal/node -run '^TestSnapshotProcessCrashes$' -count=1 -v -timeout 10m
RIVET_RAFT_SEEDS=10000 go test ./internal/raft -run TestRandomizedSchedules -count=1 -timeout 5m
RIVET_RAFT_IMPROVED=1 RIVET_RAFT_SEEDS=10000 go test ./internal/raft -run TestRandomizedSchedules -count=1 -timeout 5m
RIVET_E2E_SEEDS=20 RIVET_E2E_ROUNDS=24 go test ./internal/node -run '^TestEndToEndFaultCampaign$' -count=1 -v -timeout 25m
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
A targeted regression checks that delayed rejection messages cannot stall an
already-acknowledged follower, including after leader log compaction.

An exhaustive per-key checker validates bounded concurrent client histories
against the KV model using invocation order, response order, and returned
values. These end-to-end histories are separate from the 10,000-schedule Raft
campaign.

The seeded TCP campaign runs three concurrent clients through repeated leader
partitions, leader stop/restart, and follower outages that force snapshot
transfer after compaction. Packet loss, duplication, and reordering overlap the
client workload. Every three rounds it restarts all replicas, checks values and
deletions retained from earlier rounds, and verifies a saved retry identity.
These in-process restarts close nodes cleanly. The separate snapshot crash
matrix uses actual SIGKILL on independently running replica processes.

Each round checks 36 concurrent operations and one final read on a fresh key.
Using independent keys between rounds keeps the exhaustive search bounded;
recovery probes then check those keys across later faults and compaction. Any
request with an unsuccessful or unknown outcome fails the campaign rather than
being silently removed from the checked history.

The normal suite runs two seeds with six rounds each; `-short` runs one seed with
three rounds. Nightly CI runs 20 seeds with 24 rounds each (17,760 checked
operations), followed by four seeds with 12 rounds under the race detector
(1,776 checked operations). These counts exclude maintenance writes and recovery
probes. Set `RIVET_E2E_BASE_SEED` to choose the starting seed and
`RIVET_E2E_ARTIFACT_DIR` to save JSON histories, fault events, and final replica
statuses. CI uploads failure evidence; the extended nightly job uploads all
campaign traces. To investigate one seed, set `RIVET_E2E_SEEDS=1`, the reported
base seed, and the original round count. A seed reproduces the workload and fault
plan; actual TCP and goroutine interleavings can differ between runs.

The snapshot crash matrix covers 13 cases. For both a local checkpoint and an
incoming snapshot installation, it kills a replica after a partial temporary
file write, after the complete write, after file sync, after rename, and after
parent-directory sync. Two more cases kill the sender or receiver after roughly
64 KiB has been written to or read from a TCP connection carrying a snapshot
larger than 1 MiB. The final case kills the receiver after installation is
durable but before its Raft acknowledgement is queued. The test controller waits for the exact stage and
checks that the process actually exited from SIGKILL.

After each interrupted operation, the matrix recovers the replicas, abruptly
kills and restarts the entire cluster, and checks acknowledged values,
deletions, saved retry results, and progress on all three nodes. A receiver may
recover a completely published snapshot directly or receive it again from the
leader. These tests exercise process failure; they do not simulate power loss.
The complete matrix runs in Linux and macOS CI, under the race detector, and in
the nightly repeated suites. Set `RIVET_SNAPSHOT_ARTIFACT_DIR` to retain stage
traces and child-process logs; CI uploads them on failure.

Passing the tested executions provides evidence, not a formal proof.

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

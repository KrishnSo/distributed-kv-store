# Distributed KV Store Report

## Architecture Summary

This project implements an in-memory distributed key-value store in C++17. Each node exposes a TCP server for client and peer commands, and any live node can coordinate `GET`, `PUT`, or `DELETE`.

Core modules:

- `ConsistentHash`: virtual-node consistent hashing for primary ownership and replica ordering.
- `ClusterState`: static cluster membership plus heartbeat-driven up/down state.
- `ShardedKVStore`: 64-shard in-memory store with per-shard `std::shared_mutex` locking.
- `KVNode`: request coordinator, replication, read repair, and heartbeat loop.
- `TcpServer` / `TcpClient`: POSIX socket transport.

For a replication factor `R`, each key is stored on the primary node plus `R` successor nodes in the hash ring. If a peer is marked down, writes skip it and use the next alive ring members when possible.

## Consistency Model

The store uses eventual consistency with last-write-wins versions.

Every coordinated `PUT` or `DELETE` receives a monotonically generated timestamp-style version. Replicas apply a mutation only if the incoming version is newer than the local version. Deletes are stored as tombstones, which prevents an older value from reappearing during read repair.

Reads query reachable replicas, select the newest version observed, and repair the preferred live replicas with that value or tombstone. The implementation does not require quorum reads or quorum writes; a write succeeds if at least one target replica accepts it.

Why this model: the project prioritizes availability during node failure and keeps the design understandable. The tradeoff is that concurrent writes can resolve by last-write-wins, and a reader can observe stale data until it contacts a newer replica or read repair runs.

## CAP Tradeoff

The implementation favors availability and partition tolerance over strict consistency.

During a node failure or network partition, surviving nodes continue accepting reads and writes. Because the system does not enforce quorums, it does not provide linearizability under partitions. This is an AP-leaning design: clients keep getting service from reachable nodes, and replicas converge through version checks and read repair after communication resumes.

The store is in-memory. Replication protects against a process or node disappearing while other replicas remain alive, but it is not a substitute for a durable write-ahead log or snapshotting across full cluster restarts.

## Failure Handling

Each node runs a heartbeat loop that sends `PING` to peers. Failed heartbeats or peer command timeouts mark the peer down. Coordinators consult this live-node view when choosing replica targets and read candidates.

When `node0` was terminated in the benchmark, `node1` and `node2` continued serving requests. Preloaded keys remained readable because each key had one replica beyond its primary.

## Benchmark Results

Command used:

```bash
python3 scripts/benchmark.py --server-bin build/kv-server --operations 1500 --concurrency 12 --keys 600 --trials 5 --warmup-operations 300 --trial-settle-seconds 3
```

Configuration:

| Setting | Value |
| --- | ---: |
| Nodes | 3 |
| Replication factor | 1 |
| Trials | 5 |
| Operations per phase | 1500 |
| Warm-up operations per condition | 300 |
| Client concurrency | 12 |
| Keyspace | 600 keys |
| Write ratio | 20% |
| Heartbeat interval | 250 ms |
| Peer timeout | 150 ms |

Results:

| Phase | Successful ops | Errors | Throughput mean / median / stddev | p50 mean / median / stddev | p99 mean / median / stddev |
| --- | ---: | ---: | ---: | ---: | ---: |
| Baseline | 7500 | 0 | 4233.22 / 4314.91 / 181.73 ops/sec | 2.281 / 2.262 / 0.066 ms | 7.972 / 7.979 / 0.251 ms |
| After `node0` failure | 7500 | 0 | 3502.23 / 3527.61 / 52.95 ops/sec | 2.821 / 2.819 / 0.025 ms | 8.089 / 8.089 / 0.085 ms |

Post-failure validation: `1000/1000` sampled reads succeeded from surviving nodes across all trials.

Instrumentation:

| Metric | Baseline mean | After failure mean |
| --- | ---: | ---: |
| GET read attempts per GET | 3.0 | 2.0 |
| GET coordination time | 465.854 us | 291.506 us |
| PUT write attempts per PUT | 2.0 | 2.0 |

The original single-run throughput increase did not reproduce under controlled multi-trial conditions. Instrumentation still shows lower per-GET coordination after failure: reachable read fan-out dropped from 3.0 to 2.0 nodes per GET and average GET coordination fell from 465.854 us to 291.506 us. PUT fan-out stayed flat at 2.0 attempts per PUT, so the original increase was not caused by using fewer write replicas. In the clean run, total throughput dropped because the same client concurrency was served by two coordinator nodes instead of three, with normal local run-to-run variance layered on top.

Raw data: `benchmarks/results/latest.json`.

## Limitations And Future Work

- Add durable storage through snapshots and a write-ahead log.
- Add background anti-entropy so recovered nodes can catch up without relying on reads.
- Add configurable quorum modes for stronger read/write consistency.
- Replace per-connection worker threads with a bounded thread pool or event loop for very high connection counts.
- Add dynamic membership changes; the current cluster list is static at startup.

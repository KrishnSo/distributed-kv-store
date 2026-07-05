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
python3 scripts/benchmark.py --server-bin build/kv-server --operations 1500 --concurrency 12 --keys 600
```

Configuration:

| Setting | Value |
| --- | ---: |
| Nodes | 3 |
| Replication factor | 1 |
| Operations per phase | 1500 |
| Client concurrency | 12 |
| Keyspace | 600 keys |
| Write ratio | 20% |
| Heartbeat interval | 250 ms |
| Peer timeout | 150 ms |

Results:

| Phase | Successful ops | Errors | Throughput | p50 latency | p99 latency |
| --- | ---: | ---: | ---: | ---: | ---: |
| Baseline | 1500 | 0 | 2432.88 ops/sec | 4.872 ms | 7.277 ms |
| After `node0` failure | 1500 | 0 | 3637.95 ops/sec | 3.2 ms | 9.999 ms |

Post-failure validation: `200/200` sampled reads succeeded from surviving nodes.

The post-failure throughput was higher in this run because reads skipped the failed peer after heartbeat detection and fanned out to fewer nodes. That is an observed result from this local benchmark, not a general throughput guarantee.

Raw data: `benchmarks/results/latest.json`.

## Limitations And Future Work

- Add durable storage through snapshots and a write-ahead log.
- Add background anti-entropy so recovered nodes can catch up without relying on reads.
- Add configurable quorum modes for stronger read/write consistency.
- Replace per-connection worker threads with a bounded thread pool or event loop for very high connection counts.
- Add dynamic membership changes; the current cluster list is static at startup.

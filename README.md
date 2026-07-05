# Distributed KV Store

A fault-tolerant, TCP-based key-value store written in modern C++. It supports `GET`, `PUT`, and `DELETE`, partitions keys with consistent hashing, replicates each key to configurable peers, and keeps serving traffic when a node fails.

## Architecture

```mermaid
flowchart LR
    Client["Client or benchmark worker"] --> Any["Any cluster node"]
    Any --> Ring["Consistent hash ring"]
    Ring --> Primary["Primary owner"]
    Ring --> Replica["Replica nodes"]
    Primary <--> Replica
    N0["node0"] <--> N1["node1"]
    N1 <--> N2["node2"]
    N2 <--> N0
```

The server accepts line-oriented TCP commands and handles each connection on its own worker thread. The storage engine is a sharded in-memory map with 64 independent locks, so unrelated keys do not contend on one global mutex.

Keys are assigned with consistent hashing and virtual nodes. For a replication factor `R`, the coordinator writes to the primary owner plus `R` successors in the ring, skipping peers currently marked down by the heartbeat loop.

The consistency model is eventual consistency with last-write-wins versions and read repair. Writes stay available as long as at least one target replica can accept the update; reads query reachable replicas and return the newest version observed.

## Build

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --parallel
ctest --test-dir build --output-on-failure
```

## Run A Single Node

```bash
./build/kv-server --id node0 --host 127.0.0.1 --port 19000 --replication-factor 0
```

In another terminal:

```bash
./build/kv-client --host 127.0.0.1 --port 19000 PUT greeting hello
./build/kv-client --host 127.0.0.1 --port 19000 GET greeting
./build/kv-client --host 127.0.0.1 --port 19000 DELETE greeting
```

## Run A Local Cluster

Start three nodes with the same cluster spec:

```bash
CLUSTER="node0:127.0.0.1:19000,node1:127.0.0.1:19001,node2:127.0.0.1:19002"

./build/kv-server --id node0 --host 127.0.0.1 --port 19000 --cluster "$CLUSTER" --replication-factor 1
./build/kv-server --id node1 --host 127.0.0.1 --port 19001 --cluster "$CLUSTER" --replication-factor 1
./build/kv-server --id node2 --host 127.0.0.1 --port 19002 --cluster "$CLUSTER" --replication-factor 1
```

Clients can connect to any live node:

```bash
./build/kv-client --host 127.0.0.1 --port 19001 PUT user:42 krishna
./build/kv-client --host 127.0.0.1 --port 19002 GET user:42
```

Useful server commands:

```bash
./build/kv-client --host 127.0.0.1 --port 19000 GET some-key
./build/kv-client --host 127.0.0.1 --port 19000 PUT some-key some-value
./build/kv-client --host 127.0.0.1 --port 19000 DELETE some-key
printf "CLUSTER\n" | nc 127.0.0.1 19000
printf "STATS\n" | nc 127.0.0.1 19000
```

## Benchmark

The benchmark launches a local cluster, preloads keys, measures steady-state performance, terminates `node0`, waits for heartbeat detection, then measures again on the surviving nodes.

```bash
python3 scripts/benchmark.py --server-bin build/kv-server --operations 1500 --concurrency 12 --keys 600 --trials 5 --warmup-operations 300
```

Latest local run, aggregated over 5 trials:

| Phase | Throughput mean / median / stddev | p50 mean / median / stddev | p99 mean / median / stddev | Errors |
| --- | ---: | ---: | ---: | ---: |
| Baseline | 4233.22 / 4314.91 / 181.73 ops/sec | 2.281 / 2.262 / 0.066 ms | 7.972 / 7.979 / 0.251 ms | 0 |
| After `node0` failure | 3502.23 / 3527.61 / 52.95 ops/sec | 2.821 / 2.819 / 0.025 ms | 8.089 / 8.089 / 0.085 ms | 0 |

Post-failure read validation: `1000/1000` reads succeeded from surviving nodes across all trials.

Instrumentation showed the original single-run throughput increase did not reproduce under controlled multi-trial conditions. GET read fan-out dropped from 3.0 to 2.0 nodes after failure and average GET coordination fell from 465.854 us to 291.506 us, but total throughput dropped because the same client concurrency was served by two coordinator nodes instead of three.

Raw benchmark output is saved to `benchmarks/results/latest.json`.

## Layout

- `include/kv/` and `src/`: reusable C++ library modules
- `app/server_main.cpp`: cluster node executable
- `app/client_main.cpp`: command-line TCP client
- `tests/test_main.cpp`: hashing, replication, versioning, and concurrent TCP tests
- `scripts/benchmark.py`: local cluster benchmark and failure simulation
- `REPORT.md`: architecture, CAP tradeoffs, and benchmark analysis

## License

MIT License. See `LICENSE`.

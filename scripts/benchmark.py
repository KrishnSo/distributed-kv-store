#!/usr/bin/env python3
import argparse
import json
import os
import random
import socket
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path


class KVConnection:
    def __init__(self, endpoint, timeout):
        self.endpoint = endpoint
        self.timeout = timeout
        self.sock = None

    def connect(self):
        if self.sock is None:
            self.sock = socket.create_connection(self.endpoint, timeout=self.timeout)
            self.sock.settimeout(self.timeout)

    def close(self):
        if self.sock is not None:
            try:
                self.sock.close()
            finally:
                self.sock = None

    def request(self, command):
        self.connect()
        self.sock.sendall((command + "\n").encode("utf-8"))
        chunks = []
        while True:
            chunk = self.sock.recv(1)
            if not chunk:
                raise ConnectionError("connection closed before response")
            if chunk == b"\n":
                return b"".join(chunks).decode("utf-8", errors="replace")
            if chunk != b"\r":
                chunks.append(chunk)


def percentile(values, pct):
    if not values:
        return 0.0
    ordered = sorted(values)
    index = int(round((pct / 100.0) * (len(ordered) - 1)))
    return ordered[index]


def find_free_ports(count):
    sockets = []
    try:
        for _ in range(count):
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.bind(("127.0.0.1", 0))
            sockets.append(sock)
        return [sock.getsockname()[1] for sock in sockets]
    finally:
        for sock in sockets:
            sock.close()


def send_once(endpoint, command, timeout):
    conn = KVConnection(endpoint, timeout)
    try:
        return conn.request(command)
    finally:
        conn.close()


def wait_for_servers(endpoints, timeout):
    deadline = time.time() + timeout
    pending = set(endpoints)
    while pending and time.time() < deadline:
        for endpoint in list(pending):
            try:
                if send_once(endpoint, "PING", 0.5) == "PONG":
                    pending.remove(endpoint)
            except OSError:
                pass
        if pending:
            time.sleep(0.05)
    if pending:
        raise RuntimeError(f"servers did not become ready: {sorted(pending)}")


def start_cluster(args, ports, results_dir):
    endpoints = [("127.0.0.1", port) for port in ports]
    cluster_spec = ",".join(f"node{i}:127.0.0.1:{port}" for i, port in enumerate(ports))
    processes = []
    logs = []

    for i, port in enumerate(ports):
        log_path = results_dir / f"node{i}.log"
        log_file = log_path.open("w", encoding="utf-8")
        logs.append(log_file)
        command = [
            str(args.server_bin),
            "--id",
            f"node{i}",
            "--host",
            "127.0.0.1",
            "--port",
            str(port),
            "--cluster",
            cluster_spec,
            "--replication-factor",
            str(args.replication_factor),
            "--virtual-nodes",
            str(args.virtual_nodes),
            "--heartbeat-ms",
            str(args.heartbeat_ms),
            "--timeout-ms",
            str(args.peer_timeout_ms),
        ]
        processes.append(subprocess.Popen(command, stdout=log_file, stderr=subprocess.STDOUT))

    wait_for_servers(endpoints, 10.0)
    return endpoints, processes, logs, cluster_spec


def stop_process(process):
    if process.poll() is not None:
        return
    process.terminate()
    try:
        process.wait(timeout=3)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait(timeout=3)


def preload_keys(endpoint, keys, timeout):
    for index, key in enumerate(keys):
        response = send_once(endpoint, f"PUT {key} seed-{index}", timeout)
        if not response.startswith("OK"):
            raise RuntimeError(f"preload failed for {key}: {response}")


def run_phase(name, endpoints, keys, operations, concurrency, write_ratio, timeout):
    started = time.perf_counter()
    per_worker = [operations // concurrency] * concurrency
    for i in range(operations % concurrency):
        per_worker[i] += 1

    def worker(worker_id):
        rng = random.Random(10_000 + worker_id)
        endpoint = endpoints[worker_id % len(endpoints)]
        conn = KVConnection(endpoint, timeout)
        latencies_ms = []
        errors = 0
        successes = 0
        try:
            for op_index in range(per_worker[worker_id]):
                key = rng.choice(keys)
                if rng.random() < write_ratio:
                    command = f"PUT {key} {name}-{worker_id}-{op_index}"
                else:
                    command = f"GET {key}"

                op_started = time.perf_counter()
                try:
                    response = conn.request(command)
                    elapsed_ms = (time.perf_counter() - op_started) * 1000.0
                    if response.startswith("ERROR"):
                        errors += 1
                    else:
                        successes += 1
                        latencies_ms.append(elapsed_ms)
                except OSError:
                    errors += 1
                    conn.close()
        finally:
            conn.close()

        return latencies_ms, successes, errors

    latencies = []
    successes = 0
    errors = 0
    with ThreadPoolExecutor(max_workers=concurrency) as executor:
        for worker_latencies, worker_successes, worker_errors in executor.map(worker, range(concurrency)):
            latencies.extend(worker_latencies)
            successes += worker_successes
            errors += worker_errors

    elapsed = time.perf_counter() - started
    return {
        "name": name,
        "operations": operations,
        "successes": successes,
        "errors": errors,
        "throughput_ops_sec": round(successes / elapsed, 2) if elapsed > 0 else 0.0,
        "latency_p50_ms": round(percentile(latencies, 50), 3),
        "latency_p99_ms": round(percentile(latencies, 99), 3),
        "elapsed_sec": round(elapsed, 3),
    }


def validate_reads(endpoint, keys, count, timeout):
    successes = 0
    for key in keys[:count]:
        try:
            response = send_once(endpoint, f"GET {key}", timeout)
            if response.startswith("OK"):
                successes += 1
        except OSError:
            pass
    return successes


def main():
    parser = argparse.ArgumentParser(description="Benchmark the local distributed key-value store cluster.")
    parser.add_argument("--server-bin", type=Path, default=Path("build/kv-server"))
    parser.add_argument("--nodes", type=int, default=3)
    parser.add_argument("--replication-factor", type=int, default=1)
    parser.add_argument("--virtual-nodes", type=int, default=128)
    parser.add_argument("--operations", type=int, default=2000)
    parser.add_argument("--concurrency", type=int, default=16)
    parser.add_argument("--keys", type=int, default=1000)
    parser.add_argument("--write-ratio", type=float, default=0.2)
    parser.add_argument("--heartbeat-ms", type=int, default=250)
    parser.add_argument("--peer-timeout-ms", type=int, default=150)
    parser.add_argument("--client-timeout", type=float, default=2.0)
    parser.add_argument("--results-dir", type=Path, default=Path("benchmarks/results"))
    args = parser.parse_args()

    if args.nodes < 2:
        raise SystemExit("--nodes must be at least 2 for the failure benchmark")
    if args.replication_factor < 1:
        raise SystemExit("--replication-factor must be at least 1 for the failure benchmark")
    if not args.server_bin.exists():
        raise SystemExit(f"server binary not found: {args.server_bin}")

    args.results_dir.mkdir(parents=True, exist_ok=True)
    ports = find_free_ports(args.nodes)
    keys = [f"key-{i}" for i in range(args.keys)]

    processes = []
    logs = []
    result = {
        "config": {
            "nodes": args.nodes,
            "replication_factor": args.replication_factor,
            "operations_per_phase": args.operations,
            "concurrency": args.concurrency,
            "keys": args.keys,
            "write_ratio": args.write_ratio,
            "heartbeat_ms": args.heartbeat_ms,
            "peer_timeout_ms": args.peer_timeout_ms,
        },
        "phases": {},
        "failure": {},
    }

    try:
        endpoints, processes, logs, cluster_spec = start_cluster(args, ports, args.results_dir)
        result["config"]["cluster"] = cluster_spec

        preload_keys(endpoints[0], keys, args.client_timeout)
        baseline = run_phase(
            "baseline",
            endpoints,
            keys,
            args.operations,
            args.concurrency,
            args.write_ratio,
            args.client_timeout,
        )
        result["phases"]["baseline"] = baseline

        failed_index = 0
        stop_process(processes[failed_index])
        processes[failed_index] = None
        time.sleep(max(1.0, args.heartbeat_ms / 1000.0 * 4))

        alive_endpoints = [endpoint for i, endpoint in enumerate(endpoints) if i != failed_index]
        after_failure = run_phase(
            "after_node0_failure",
            alive_endpoints,
            keys,
            args.operations,
            args.concurrency,
            args.write_ratio,
            args.client_timeout,
        )
        result["phases"]["after_node0_failure"] = after_failure

        read_checks = min(200, len(keys))
        read_successes = validate_reads(alive_endpoints[0], keys, read_checks, args.client_timeout)
        result["failure"] = {
            "terminated_node": "node0",
            "surviving_endpoints": [f"{host}:{port}" for host, port in alive_endpoints],
            "post_failure_read_checks": read_checks,
            "post_failure_read_successes": read_successes,
        }

        output_path = args.results_dir / "latest.json"
        output_path.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")

        print(f"Baseline: {baseline['throughput_ops_sec']} ops/sec, "
              f"p50={baseline['latency_p50_ms']} ms, p99={baseline['latency_p99_ms']} ms, "
              f"errors={baseline['errors']}")
        print(f"After node0 failure: {after_failure['throughput_ops_sec']} ops/sec, "
              f"p50={after_failure['latency_p50_ms']} ms, p99={after_failure['latency_p99_ms']} ms, "
              f"errors={after_failure['errors']}")
        print(f"Post-failure read checks: {read_successes}/{read_checks}")
        print(f"Results written to {output_path}")
    finally:
        for process in processes:
            if process is not None:
                stop_process(process)
        for log in logs:
            log.close()


if __name__ == "__main__":
    main()

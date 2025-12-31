"""Measures what replication costs, and how many reads the cluster can serve.

The router, all three nodes and the clients share this one computer, and "the
network" is its loopback interface. The numbers show the cost of the extra
steps in this program. They say nothing about real, separate machines.
"""

import json
import os
import platform
import random
import statistics
import tempfile
import time
from concurrent.futures import ProcessPoolExecutor
from contextlib import contextmanager
from http.client import HTTPConnection
from pathlib import Path
from threading import Thread

from cluster import ROOT, ProcessCluster

REPEATS = 3
WRITES = 1000
READ_SECONDS = 5
KEYS = [f"key-{i}" for i in range(1000)]
VALUE = "x" * 100


@contextmanager
def running_cluster(node_script: str):
    # Inside the repository, because /tmp is often kept in memory, where waiting
    # for the disk costs nothing.
    scratch = ROOT / "bench-data"
    scratch.mkdir(exist_ok=True)
    with tempfile.TemporaryDirectory(dir=scratch) as directory:
        cluster = ProcessCluster(Path(directory), node_script)
        try:
            cluster.start()
            yield cluster
        finally:
            cluster.close()


def request(connection: HTTPConnection, method: str, key: str, body: str | None = None) -> None:
    connection.request(method, f"/kv/{key}", body, {"content-type": "application/json"})
    reply = connection.getresponse()
    reply.read()
    assert reply.status == 200, f"{method} {key} returned {reply.status}"


def write_latencies(node_script: str) -> list[float]:
    """Milliseconds for each of WRITES writes, sent one after another."""
    body = json.dumps({"value": VALUE})
    pick = random.Random(1)
    latencies = []
    with running_cluster(node_script) as cluster:
        connection = HTTPConnection("127.0.0.1", cluster.router.port)
        for _ in range(200):  # Warm up.
            request(connection, "PUT", pick.choice(KEYS), body)
        for _ in range(WRITES):
            started = time.perf_counter()
            request(connection, "PUT", pick.choice(KEYS), body)
            latencies.append((time.perf_counter() - started) * 1000)
        connection.close()
    return latencies


def read_until(port: int, deadline: float, seed: int, counts: list[int]) -> None:
    connection = HTTPConnection("127.0.0.1", port)
    pick = random.Random(seed)
    done = 0
    while time.time() < deadline:
        request(connection, "GET", pick.choice(KEYS))
        done += 1
    connection.close()
    counts.append(done)


def client_process(port: int, clients: int, start: float, seed: int) -> int:
    """Several clients in one process. They all begin at the same moment."""
    counts: list[int] = []
    deadline = start + READ_SECONDS
    threads = [
        Thread(target=read_until, args=(port, deadline, seed + i, counts)) for i in range(clients)
    ]
    time.sleep(max(0, start - time.time()))
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert len(counts) == clients, "a client failed"
    return sum(counts)


def cpu_seconds(pid: int) -> float:
    """CPU time a process has used so far (Linux)."""
    fields = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
    return (int(fields[11]) + int(fields[12])) / os.sysconf("SC_CLK_TCK")


def reads_per_second(cluster: ProcessCluster, clients: int) -> tuple[float, float]:
    """Returns the rate, and the share of one CPU core the router used."""
    # At most ten processes, so that Python clients don't limit each other much.
    processes = min(clients, 10)
    router = cluster.router.process.pid
    with ProcessPoolExecutor(processes) as pool:
        start = time.time() + 1
        before = cpu_seconds(router)
        jobs = [
            pool.submit(client_process, cluster.router.port, clients // processes, start, i * 100)
            for i in range(processes)
        ]
        total = sum(job.result() for job in jobs)
    return total / READ_SECONDS, (cpu_seconds(router) - before) / READ_SECONDS


def cpu_name() -> str:
    for line in Path("/proc/cpuinfo").read_text().splitlines():
        if line.startswith("model name"):
            return line.split(": ")[1]
    return "unknown CPU"


def spread(values: list[float], digits: int) -> str:
    low, high = min(values), max(values)
    return f"{statistics.median(values):.{digits}f} ({low:.{digits}f} to {high:.{digits}f})"


def main() -> None:
    print(f"{cpu_name()}, {platform.system()} {platform.release()}, "
          f"Python {platform.python_version()}")
    print("Router, nodes and clients all share this computer.")

    print(f"\nWrite latency in ms: one client, {WRITES} writes of {len(VALUE)} bytes,")
    print(f"median of {REPEATS} runs (lowest to highest run)")
    scripts = {"with replication": "node.py", "without": "unreplicated_node.py"}
    runs = {name: [] for name in scripts}
    for _ in range(REPEATS):  # Alternate, so a busy moment doesn't hit only one.
        for name, script in scripts.items():
            runs[name].append(statistics.quantiles(write_latencies(script), n=100))
    for name, percentiles in runs.items():
        for p in (50, 95, 99):
            print(f"  {name:17} p{p}: {spread([run[p - 1] for run in percentiles], 2)}")

    print(f"\nReads per second, {READ_SECONDS} s each, median of {REPEATS} runs (lowest to highest)")
    with running_cluster("node.py") as cluster:
        connection = HTTPConnection("127.0.0.1", cluster.router.port)
        for key in KEYS:
            request(connection, "PUT", key, json.dumps({"value": VALUE}))
        connection.close()
        results = {clients: [] for clients in (1, 10, 50)}
        for _ in range(REPEATS):
            for clients, rates in results.items():
                rates.append(reads_per_second(cluster, clients))
        for clients, rates in results.items():
            rate = spread([rate for rate, _ in rates], 0)
            router = statistics.median(share for _, share in rates)
            print(f"  {clients:2} clients: {rate}, router used {router:.0%} of a core")


if __name__ == "__main__":
    main()

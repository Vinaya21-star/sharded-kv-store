# Sharded key-value store

A key-value store that spreads its keys over three nodes and keeps two copies of
each one. It shows what still works, and what is refused, when a node dies.

Work in progress.

## Run

```bash
docker compose up --build          # the router answers on 127.0.0.1:8010
KV_PORT=9000 docker compose up     # or on a port you choose
curl -X PUT 127.0.0.1:8010/kv/caf%C3%A9 -H 'content-type: application/json' -d '{"value": "open"}'
```

**Not run yet:** the containers were never started, because Docker wasn't available
to the account this was built with. `docker compose config` accepts the file.

## Build and test

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements-dev.txt
.venv/bin/pytest
```

## Results

`.venv/bin/python benchmark.py`, on an Intel Core i7-14700HX (mixed performance and
efficiency cores), Linux 7.3.8, Python 3.14.10, data on an ext4 NVMe disk, with a
desktop session running. **The router, all three nodes and the clients share this one
computer**, as local processes and not containers. The numbers show what the extra steps
cost, not the speed of real, separate machines.

| Write latency, one client, 100-byte values | p50 | p95 | p99 |
|---|---|---|---|
| With replication | 20.4 ms | 25.5 ms | 26.8 ms |
| Without replication | 9.8 ms | 11.3 ms | 11.9 ms |

| Clients | Reads per second | Router's CPU use |
|---|---|---|
| 1 | 581 | 69% of a core |
| 10 | 982 | 98% of a core |
| 50 | 739 | 100% of a core |

Each number is the median of 3 runs. Replication about doubles the latency, because a
write waits for two disks in turn. Reads stop growing once the router, a single Python
process, has filled its core; with 50 clients it gets slower.

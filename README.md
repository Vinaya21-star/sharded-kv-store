# Sharded key-value store

A key-value store that spreads its keys over three nodes and keeps two copies of each
one, on different nodes. When a node dies every key can still be read, and no write that
was confirmed is lost.

## Run

```bash
docker compose up --build          # the router answers on 127.0.0.1:8010
KV_PORT=9000 docker compose up     # or on a port you choose
curl -X PUT 127.0.0.1:8010/kv/caf%C3%A9 -H 'content-type: application/json' -d '{"value": "open"}'
curl 127.0.0.1:8010/kv/caf%C3%A9
```

**Not run yet:** the containers. Docker wasn't available to the account this was built
with, so `docker compose config` accepts the files but nothing was built or started.
Everything below was run with the same programs as separate local processes.

## Test

```bash
python3 -m venv .venv && .venv/bin/pip install -r requirements-dev.txt
.venv/bin/pytest                                  # everything
./run_failure_tests.sh --rounds 45                # only the failure tests, more rounds
./run_failure_tests.sh --backend compose          # the same in containers (not run yet)
```

## Design

Shard = SHA-256 of the key, modulo 3. Shard *n* has its primary on node *n* and its
replica on the next node. The router (`router.py`) sends writes to the primary, and reads
to the primary or, if that can't answer, the replica. Each node (`node.py`,
`replication.py`) keeps its data in SQLite (`store.py`).

```
client        router        primary                         replica
  |--- PUT ---->|--- PUT ----->| lock the shard                |
  |             |              | version = current + 1         |
  |             |              |--- entry, version, epoch ---->| save if newer
  |             |              |<---------- confirmed ---------|
  |             |              | save, unlock                  |
  |<--- 200 ----|<---- 200 ----|                               |
                               no confirmation: 503, and no more
                               writes until both copies are synced
```

| Nodes down | Reads | Writes |
|---|---|---|
| 0 | all keys | all keys |
| 1 | all keys | one shard of three; 503 for the other two |
| 2 | two shards of three; 503 for the third | none, 503 |

With one node down two shards refuse writes, because that node holds a copy of both.
This is the price of never confirming a write that only one node has. A 503 means "can't
check" or "not confirmed", and is never used for a missing key, which is a 404.

- **Sync.** After a restart or an unconfirmed write, the copies are compared and the
  higher version of each key wins. Deletes are saved as entries, so a stale copy can't
  bring a key back. A restarted node answers 503 for a shard until this is done.
- **No deadlock.** Only a primary's writes and a node's own syncs take a shard's lock.
  Requests from other nodes never do, so two nodes can sync with each other at once.
- **Late messages.** A write that timed out may still reach the replica later. Each sync
  starts a new epoch, and the replica refuses messages from an older one. So one version
  number never stands for two values. For the same reason the primary drops requests the
  router has stopped waiting for.
- **No automatic failover.** If a primary is alive but unreachable, promoting its replica
  would give two nodes that both accept writes.

## Results

**Failures:** in 45 rounds, six clients kept writing while one node was killed (SIGKILL),
stopped (SIGTERM) or frozen (SIGSTOP), 15 rounds each. 23,173 writes were confirmed, and
none was lost. Separate tests kill a primary between the replica's save and its own.

**Speed:** `.venv/bin/python benchmark.py`, median of 3 runs, on an Intel Core i7-14700HX
(mixed performance and efficiency cores), Linux 7.3.8, Python 3.14.10, ext4 on NVMe, with
a desktop session running. **The router, nodes and clients all share this one computer**,
so this shows what the extra steps cost, not the speed of real, separate machines.

| Write latency, one client, 100-byte values | p50 | p95 | p99 |
|---|---|---|---|
| With replication | 20.4 ms | 25.5 ms | 26.8 ms |
| Without | 9.8 ms | 11.3 ms | 11.9 ms |

| Clients | Reads per second | Router's CPU use |
|---|---|---|
| 1 | 581 | 69% of a core |
| 10 | 982 | 98% of a core |
| 50 | 739 | 100% of a core |

Replication doubles the latency because the two nodes save one after the other. Reads stop
growing once the router, a single Python process, fills its core; 50 clients are slower
than 10.

## Known limits

- A write that got a 503 may still have been applied, so a later read can show it. Until
  the sync is done, the two copies can answer differently about such a write.
- Dropping late requests compares the router's clock with the primary's. On separate
  machines the clocks must agree to well within a second.
- While a node is frozen rather than dead, each read that tries it first takes 1.5 s.
- The number of nodes is fixed. With a fourth, `hash % 4` would move about 3 keys in 4.
- Keys and values are text, values up to 65,536 characters. Deleted entries are never
  cleaned up. There is no login, so ports are only opened on 127.0.0.1.

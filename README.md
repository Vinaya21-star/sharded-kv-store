# Sharded Key-Value Store

A local Python experiment in splitting keys across three storage processes. A small router chooses where each request goes.

## Run it

With Python 3, create a virtual environment and run the self-contained demo.

```bash
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements-dev.txt
.venv/bin/python demo.py
.venv/bin/python -m pytest
```

The demo starts three nodes and the router, writes and reads a key, prints the shard number, and stops the processes.

## How it works

Start with [sharding.py](sharding.py). A stable hash maps a key to one of three shard numbers. [router.py](router.py) forwards the request to that node, and each node writes to its own SQLite database.

## Try changing it

Change the key in [demo.py](demo.py) and see which shard answers. Try two keys that use different shards.

## Scope

Each key has one copy. If a node stops, requests for its shard return an error. The exercise focuses on routing and partitioning.

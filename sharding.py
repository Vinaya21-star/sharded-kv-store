"""Which shard a key belongs to, and which nodes hold that shard."""

import hashlib

NODES = 3


def shard_of(key: str) -> int:
    # Not Python's hash(): it is randomised per process, so the router and the
    # nodes would disagree about where a key lives.
    digest = hashlib.sha256(key.encode("utf-8")).digest()
    return int.from_bytes(digest[:8], "big") % NODES


def primary_of(shard: int) -> int:
    return shard


def replica_of(shard: int) -> int:
    return (shard + 1) % NODES

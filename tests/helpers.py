from itertools import count

import httpx

from sharding import primary_of, replica_of, shard_of


def keys_in(shard: int, how_many: int, prefix: str = "key") -> list[str]:
    """The first keys called prefix-0, prefix-1, ... that live in this shard."""
    names = (f"{prefix}-{i}" for i in count())
    found = (name for name in names if shard_of(name) == shard)
    return [next(found) for _ in range(how_many)]


def key_in(shard: int, prefix: str = "key") -> str:
    return keys_in(shard, 1, prefix)[0]


def dump(node, shard: int) -> dict[str, dict]:
    """All of a node's entries for a shard, deleted ones included, by key."""
    entries, after = {}, ""
    with httpx.Client(base_url=node.url) as client:
        while True:
            reply = client.get(f"/shard/{shard}/dump", params={"after": after})
            page = reply.raise_for_status().json()
            if not page:
                return entries
            entries |= {entry["key"]: entry for entry in page}
            after = page[-1]["key"]


def both_copies(cluster, shard: int) -> dict[str, dict]:
    """The shard's entries, after checking that both nodes hold the same ones."""
    primary = dump(cluster.nodes[primary_of(shard)], shard)
    replica = dump(cluster.nodes[replica_of(shard)], shard)
    assert primary == replica
    return primary


# Everything a URL could mangle: spaces, slashes, accents, escapes, dot segments.
AWKWARD_KEYS = [
    "two words", "a/b/c", "/leading", "trailing/", "a//b", "café", "日本語", "100%", "%2F",
    "a?b=c#d", "a+b", ".", "..", "../up", "a/../b", "tab\there", "null\0byte",
]

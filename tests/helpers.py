from itertools import count

from sharding import shard_of


def keys_in(shard: int, how_many: int, prefix: str = "key") -> list[str]:
    """The first keys called prefix-0, prefix-1, ... that live in this shard."""
    names = (f"{prefix}-{i}" for i in count())
    found = (name for name in names if shard_of(name) == shard)
    return [next(found) for _ in range(how_many)]


def key_in(shard: int, prefix: str = "key") -> str:
    return keys_in(shard, 1, prefix)[0]


# Everything a URL could mangle: spaces, slashes, accents, escapes, dot segments.
AWKWARD_KEYS = [
    "two words", "a/b/c", "/leading", "trailing/", "a//b", "café", "日本語", "100%", "%2F",
    "a?b=c#d", "a+b", ".", "..", "../up", "a/../b", "tab\there", "null\0byte",
]

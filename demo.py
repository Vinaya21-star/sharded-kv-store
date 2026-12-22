"""Start three local shards, write one key, then read it back."""

from pathlib import Path
from tempfile import TemporaryDirectory

import httpx

from cluster import ProcessCluster
from sharding import shard_of


def main():
    key = "fruit"
    with TemporaryDirectory(prefix="shard-demo-") as directory:
        cluster = ProcessCluster(Path(directory))
        try:
            cluster.start()
            url = f"{cluster.router.url}/kv/{key}"
            put = httpx.put(url, json={"value": "pear"}, timeout=2, trust_env=False)
            put.raise_for_status()
            get = httpx.get(url, timeout=2, trust_env=False)
            get.raise_for_status()
            print(f"Shard {shard_of(key)} returned {get.json()['value']!r} for {key!r}.")
        finally:
            cluster.close()


if __name__ == "__main__":
    main()

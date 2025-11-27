import random
import subprocess
import sys
from collections import Counter
from pathlib import Path

import sharding


def test_random_keys_spread_evenly():
    rng = random.Random(10)
    keys = {"".join(rng.choices("abcdefghijklmnopqrstuvwxyz0123456789", k=12)) for _ in range(10_000)}
    counts = Counter(sharding.shard_of(key) for key in keys)
    assert set(counts) == {0, 1, 2}
    for count in counts.values():
        assert abs(count / len(keys) - 1 / 3) < 0.02


def test_every_process_picks_the_same_shard():
    keys = ["user:1", "två ord", "a/b/c", "日本"]
    script = f"import sharding; print([sharding.shard_of(k) for k in {keys!r}])"
    root = Path(__file__).parent.parent
    for seed in ("1", "2"):
        result = subprocess.run(
            [sys.executable, "-X", "utf8", "-c", script],
            cwd=root, env={"PYTHONHASHSEED": seed}, capture_output=True, text=True, check=True,
        )
        assert result.stdout.strip() == str([sharding.shard_of(k) for k in keys])


def test_primary_and_replica_are_different_nodes():
    layout = [(sharding.primary_of(s), sharding.replica_of(s)) for s in range(3)]
    assert layout == [(0, 1), (1, 2), (2, 0)]

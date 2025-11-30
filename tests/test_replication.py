import time
from concurrent.futures import ThreadPoolExecutor

import httpx
from helpers import key_in, keys_in


def copies(cluster, shard: int, key: str) -> list[dict | None]:
    """What the primary and the replica each hold, asked directly."""
    replies = [httpx.get(f"{cluster.nodes[n].url}/kv/{key}") for n in (shard, (shard + 1) % 3)]
    return [reply.json() if reply.status_code == 200 else None for reply in replies]


def test_both_copies_hold_every_write(cluster, client):
    for shard in range(3):
        for number, key in enumerate(keys_in(shard, 5)):
            for version in (1, 2, 3):
                value = f"{number}-{version}"
                assert client.put(f"/kv/{key}", json={"value": value}).status_code == 200
                expected = {"key": key, "value": value, "version": version}
                assert copies(cluster, shard, key) == [expected, expected]
            assert client.delete(f"/kv/{key}").status_code == 200
            assert copies(cluster, shard, key) == [None, None]


def test_concurrent_writes_to_one_key_get_an_order(cluster, client):
    key = key_in(0)

    def write(i):
        return client.put(f"/kv/{key}", json={"value": f"writer {i}"}).json()["version"], i

    with ThreadPoolExecutor(20) as pool:
        results = sorted(pool.map(write, range(100)))
    assert [version for version, _ in results] == list(range(1, 101))
    last = {"key": key, "value": f"writer {results[-1][1]}", "version": 100}
    assert copies(cluster, 0, key) == [last, last]


def test_no_write_without_the_replica(cluster, client):
    key = key_in(0)
    assert client.put(f"/kv/{key}", json={"value": "old"}).status_code == 200
    cluster.nodes[1].kill()
    for _ in range(2):
        assert client.put(f"/kv/{key}", json={"value": "new"}).status_code == 503
        assert client.delete(f"/kv/{key}").status_code == 503
    assert client.get(f"/kv/{key}").json()["value"] == "old"
    # Shard 2 lives on nodes 2 and 0, so it is not affected.
    assert client.put(f"/kv/{key_in(2)}", json={"value": "x"}).status_code == 200


def test_a_hung_replica_is_a_failure_within_the_timeout(cluster, client):
    cluster.nodes[1].pause()
    started = time.monotonic()
    reply = client.put(f"/kv/{key_in(0)}", json={"value": "x"})
    assert reply.status_code == 503
    assert "did not confirm" in reply.json()["detail"]
    assert time.monotonic() - started < 1.5
    # The shard is now marked, so the next write is refused without waiting.
    started = time.monotonic()
    assert client.put(f"/kv/{key_in(0)}", json={"value": "x"}).status_code == 503
    assert time.monotonic() - started < 0.5


def replicate(node, key, version, value):
    entry = {"key": key, "version": version, "value": value, "deleted": value is None}
    return httpx.post(node.url + "/replicate", json=entry).status_code


def test_replica_ignores_repeated_and_late_entries(cluster):
    key, replica = key_in(0), cluster.nodes[1]
    assert replicate(replica, key, 5, "five") == 200
    assert replicate(replica, key, 5, "five") == 200
    assert replicate(replica, key, 4, "four") == 409
    assert replicate(replica, key, 5, "another five") == 409
    assert httpx.get(f"{replica.url}/kv/{key}").json()["value"] == "five"


def test_only_the_primary_takes_writes(cluster):
    key = key_in(0)
    for node in (cluster.nodes[1], cluster.nodes[2]):
        assert httpx.put(f"{node.url}/kv/{key}", json={"value": "x"}).status_code == 421
    for node in (cluster.nodes[0], cluster.nodes[2]):
        assert replicate(node, key, 1, "x") == 421

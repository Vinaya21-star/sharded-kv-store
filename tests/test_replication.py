import time
from concurrent.futures import ThreadPoolExecutor

import httpx
from helpers import both_copies, key_in, keys_in


def test_both_copies_hold_every_write(cluster, client):
    for shard in range(3):
        for key in keys_in(shard, 3):
            for version in (1, 2, 3):
                value = f"value {version}"
                assert client.put(f"/kv/{key}", json={"value": value}).status_code == 200
                expected = {"key": key, "version": version, "value": value, "deleted": False}
                assert both_copies(cluster, shard)[key] == expected
            assert client.delete(f"/kv/{key}").status_code == 200
            expected = {"key": key, "version": 4, "value": None, "deleted": True}
            assert both_copies(cluster, shard)[key] == expected


def test_concurrent_writes_to_one_key_get_an_order(cluster, client):
    key = key_in(0)

    def write(i):
        return client.put(f"/kv/{key}", json={"value": f"writer {i}"}).json()["version"], i

    with ThreadPoolExecutor(20) as pool:
        results = sorted(pool.map(write, range(100)))
    assert [version for version, _ in results] == list(range(1, 101))
    last = both_copies(cluster, 0)[key]
    assert (last["version"], last["value"]) == (100, f"writer {results[-1][1]}")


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
    # The shard now needs sync, so the next write is refused without waiting.
    started = time.monotonic()
    assert client.put(f"/kv/{key_in(0)}", json={"value": "x"}).status_code == 503
    assert time.monotonic() - started < 0.5


def replicate(node, epoch, key, version, value):
    entry = {"key": key, "version": version, "value": value, "deleted": value is None}
    return httpx.post(node.url + "/replicate", json={"epoch": epoch, "entry": entry}).status_code


def test_replica_ignores_repeated_and_late_entries(cluster):
    key, replica = key_in(0), cluster.nodes[1]
    epoch = httpx.post(f"{replica.url}/shard/0/epoch").json()["epoch"]
    assert replicate(replica, epoch, key, 5, "five") == 200
    assert replicate(replica, epoch, key, 5, "five") == 200
    assert replicate(replica, epoch, key, 4, "four") == 409
    assert replicate(replica, epoch, key, 5, "another five") == 409
    assert httpx.get(f"{replica.url}/kv/{key}").json()["value"] == "five"


def test_dump_is_refused_by_the_node_without_a_copy(cluster):
    assert httpx.get(f"{cluster.nodes[2].url}/shard/0/dump").status_code == 421


def test_only_the_primary_takes_writes(cluster):
    key = key_in(0)
    for node in (cluster.nodes[1], cluster.nodes[2]):
        assert httpx.put(f"{node.url}/kv/{key}", json={"value": "x"}).status_code == 421
    for node in (cluster.nodes[0], cluster.nodes[2]):
        assert replicate(node, 1, key, 1, "x") == 421
        assert httpx.post(f"{node.url}/shard/0/epoch").status_code == 421


def test_a_message_from_before_a_sync_is_refused(cluster, client):
    """The primary gave up on a write and synced. Then the write arrives after all."""
    key, (primary, replica, _) = key_in(0), cluster.nodes
    assert client.put(f"/kv/{key}", json={"value": "one"}).status_code == 200
    # A cluster that started once has synced once, so the current epoch is 1.
    old_epoch = 1
    primary.kill()
    primary.start()
    cluster.wait_ready()
    assert replicate(replica, old_epoch, key, 2, "late") == 409
    assert both_copies(cluster, 0)[key]["value"] == "one"
    # So version 2 is still free, and means the same thing on both nodes.
    assert client.put(f"/kv/{key}", json={"value": "two"}).json()["version"] == 2
    assert both_copies(cluster, 0)[key]["value"] == "two"


def test_a_restarted_replica_still_accepts_its_primary(cluster, client):
    replica = cluster.nodes[1]
    replica.kill()
    replica.start()
    cluster.wait_ready()
    # The primary never noticed, and its first write must not be refused.
    assert client.put(f"/kv/{key_in(0)}", json={"value": "x"}).status_code == 200
    both_copies(cluster, 0)


def test_a_write_the_router_gave_up_on_is_not_applied_later(cluster, client):
    """The client was told 503. By the time the primary wakes up, the client may
    have written something newer, which the old request must not replace."""
    key, primary = key_in(0), cluster.nodes[0]
    assert client.put(f"/kv/{key}", json={"value": "old"}).status_code == 200
    primary.pause()
    assert client.put(f"/kv/{key}", json={"value": "given up on"}).status_code == 503
    assert client.delete(f"/kv/{key}").status_code == 503
    primary.resume()
    cluster.wait_ready()
    time.sleep(0.5)  # Time for the old requests to do their damage.
    entry = both_copies(cluster, 0)[key]
    assert (entry["version"], entry["value"]) == (1, "old")

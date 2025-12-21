"""Catching up after failures. Every failure here is a real signal to a real process."""

from threading import Thread

import httpx
import pytest
from helpers import AWKWARD_KEYS, both_copies, dump, key_in, keys_in

from cluster import wait_until
from keys import key_url
from sharding import primary_of, replica_of


def put(client, key, value):
    return client.put(key_url(key), json={"value": value}).status_code


def get(client, key):
    reply = client.get(key_url(key))
    return reply.json()["value"] if reply.status_code == 200 else reply.status_code


def test_a_restarted_node_serves_nothing_until_it_has_synced(cluster, client):
    keys = [key_in(shard) for shard in range(3)]
    for key in keys:
        assert put(client, key, "x") == 200
    cluster.nodes[0].kill()
    cluster.nodes[1].kill()
    cluster.nodes[0].start()
    # Node 0 shares shard 2 with node 2, which is up. Shard 0 needs node 1.
    wait_until(lambda: get(client, keys[2]) == "x" and put(client, keys[2], "x") == 200)
    with httpx.Client(base_url=cluster.nodes[0].url) as node0:
        assert get(node0, keys[2]) == "x"
        assert get(node0, keys[0]) == 503
        assert put(node0, keys[0], "y") == 503
        health = node0.get("/health")
    assert health.status_code == 503 and not health.json()["ready"]
    assert get(client, keys[0]) == 503  # Not 404: nobody can check.
    cluster.nodes[1].start()
    cluster.wait_ready()
    assert [get(client, key) for key in keys] == ["x", "x", "x"]


@pytest.mark.parametrize("away", [0, 1, 2])
def test_return(cluster, client, away):
    """Change and delete keys while a node is away, then bring it back."""
    for shard in range(3):
        for key in keys_in(shard, 4):
            assert put(client, key, "before") == 200
    cluster.nodes[away].stop()
    unaffected = (away + 1) % 3
    kept, deleted, *_ = keys_in(unaffected, 4)
    assert put(client, kept, "while away") == 200
    assert client.delete(key_url(deleted)).status_code == 200
    for shard in range(3):
        if shard != unaffected:
            assert put(client, key_in(shard), "refused") == 503

    cluster.nodes[away].start()
    cluster.wait_ready()
    assert get(client, kept) == "while away"
    assert get(client, deleted) == 404
    for shard in range(3):
        assert put(client, key_in(shard, "after"), "after") == 200
        both_copies(cluster, shard)


@pytest.mark.parametrize("behind", [primary_of(0), replica_of(0)])
def test_a_copy_that_is_behind_does_not_undo_a_delete(cluster, client, behind):
    key = key_in(0)
    assert put(client, key, "old") == 200
    assert client.delete(key_url(key)).status_code == 200
    cluster.nodes[behind].stop()
    cluster.nodes[behind].edit_database(
        "UPDATE entries SET version = 1, value = 'old', deleted = 0 WHERE key = ?", key
    )
    cluster.nodes[behind].start()
    cluster.wait_ready()
    assert get(client, key) == 404
    entry = both_copies(cluster, 0)[key]
    assert entry["deleted"] and entry["version"] == 2


def test_an_empty_disk_is_filled_again(cluster, client):
    """More than one page of entries, with every awkward key, in both roles."""
    keys = keys_in(0, 150) + keys_in(2, 150) + AWKWARD_KEYS
    for key in keys:
        assert put(client, key, f"value of {key}") == 200
    before = [both_copies(cluster, shard) for shard in range(3)]
    cluster.nodes[0].kill()
    cluster.nodes[0].edit_database("DELETE FROM entries")
    cluster.nodes[0].start()
    cluster.wait_ready()
    assert [both_copies(cluster, shard) for shard in range(3)] == before


def test_primary_dies_after_the_replica_saved_but_before_it_did(cluster, client):
    key, (primary, replica, _) = key_in(0), cluster.nodes
    assert put(client, key, "old") == 200
    replies = []
    with primary.database_locked():
        writer = Thread(target=lambda: replies.append(put(client, key, "new")))
        writer.start()
        wait_until(lambda: dump(replica, 0)[key]["version"] == 2)
        primary.kill()
        writer.join()
    assert replies == [503]
    primary.start()
    cluster.wait_ready()
    # Version 2 must not be used again for something else, so it is adopted.
    assert both_copies(cluster, 0)[key]["value"] == "new"
    assert client.put(key_url(key), json={"value": "newer"}).json()["version"] == 3
    assert both_copies(cluster, 0)[key]["value"] == "newer"


def test_replica_dies_while_saving_a_write(cluster, client):
    key, replica = key_in(0), cluster.nodes[1]
    assert put(client, key, "old") == 200
    with replica.database_locked():
        assert put(client, key, "lost") == 503
        replica.kill()
    assert get(client, key) == "old"
    replica.start()
    cluster.wait_ready()
    assert both_copies(cluster, 0)[key]["value"] == "old"
    assert client.put(key_url(key), json={"value": "next"}).json()["version"] == 2
    assert both_copies(cluster, 0)[key]["value"] == "next"


def test_an_unconfirmed_write_is_settled_before_the_next_one(cluster, client):
    key, replica = key_in(0), cluster.nodes[1]
    assert put(client, key, "old") == 200
    replica.pause()
    assert put(client, key, "unknown") == 503
    assert put(client, key, "refused") == 503
    assert get(client, key) == "old"  # Reads go on.
    replica.resume()
    cluster.wait_ready()
    settled = both_copies(cluster, 0)[key]
    assert (settled["version"], settled["value"]) in [(1, "old"), (2, "unknown")]
    reply = client.put(key_url(key), json={"value": "next"}).json()
    assert reply["version"] == settled["version"] + 1
    assert both_copies(cluster, 0)[key]["value"] == "next"


def test_needs_sync_holds_across_a_restart_of_the_primary(cluster, client):
    key, (primary, replica, _) = key_in(0), cluster.nodes
    assert put(client, key, "old") == 200
    replica.kill()
    assert put(client, key, "refused") == 503
    primary.kill()
    primary.start()
    with httpx.Client(base_url=primary.url) as direct:
        assert put(direct, key, "refused") == 503
    replica.start()
    cluster.wait_ready()
    assert put(client, key, "accepted") == 200
    both_copies(cluster, 0)


def test_all_nodes_syncing_at_once_do_not_block_each_other(cluster, client):
    """Every node is ahead on one shard and behind on another, then all start."""
    keys = [key for shard in range(3) for key in keys_in(shard, 120)]
    for key in keys:
        assert put(client, key, "old") == 200
    for _ in range(3):
        for node in cluster.nodes:
            node.kill()
        for number, node in enumerate(cluster.nodes):
            node.edit_database(
                "UPDATE entries SET version = version + 1, value = 'new' WHERE shard = ?", str(number)
            )
        for node in cluster.nodes:
            node.launch()
        cluster.wait_ready()
    for shard in range(3):
        entries = both_copies(cluster, shard).values()
        assert [entry["version"] for entry in entries] == [4] * 120

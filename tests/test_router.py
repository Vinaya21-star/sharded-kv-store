import time

import httpx
import pytest
from helpers import AWKWARD_KEYS, key_in, keys_in

from keys import key_url
from sharding import shard_of


def test_each_key_is_stored_on_its_primary(cluster, client):
    for i in range(30):
        key = f"key-{i}"
        assert client.put(f"/kv/{key}", json={"value": str(i)}).status_code == 200
        assert client.get(f"/kv/{key}").json()["value"] == str(i)
        assert httpx.get(cluster.nodes[shard_of(key)].url + f"/kv/{key}").json()["value"] == str(i)


def test_awkward_keys_work_through_the_router(client):
    for key in AWKWARD_KEYS:
        assert client.put(key_url(key), json={"value": f"value of {key}"}).status_code == 200
    for key in AWKWARD_KEYS:
        assert client.get(key_url(key)).json()["value"] == f"value of {key}"
    for key in AWKWARD_KEYS:
        assert client.delete(key_url(key)).status_code == 200
        assert client.get(key_url(key)).status_code == 404


def test_bad_requests_are_the_clients_fault(client):
    assert client.get("/kv/").status_code == 400
    assert client.get("/kv/%FF").status_code == 400
    assert client.put("/kv/a", json={"value": 1}).status_code == 422
    assert client.get("/kv/missing").status_code == 404
    assert client.delete("/kv/missing").status_code == 404


@pytest.mark.parametrize("dead", [0, 1, 2])
def test_every_key_is_readable_with_any_one_node_down(cluster, client, dead):
    keys = [key for shard in range(3) for key in keys_in(shard, 3)]
    for key in keys:
        assert client.put(f"/kv/{key}", json={"value": f"value of {key}"}).status_code == 200
    cluster.nodes[dead].kill()
    for key in keys:
        assert client.get(f"/kv/{key}").json()["value"] == f"value of {key}"
    # Still able to check, so a missing key is a real "not found".
    for shard in range(3):
        assert client.get(f"/kv/{key_in(shard, 'missing')}").status_code == 404


def test_a_hung_primary_does_not_block_reads(cluster, client):
    key = key_in(0)
    client.put(f"/kv/{key}", json={"value": "x"})
    cluster.nodes[0].pause()
    started = time.monotonic()
    assert client.get(f"/kv/{key}").json()["value"] == "x"
    assert time.monotonic() - started < 2.5


@pytest.mark.parametrize("alive", [0, 1, 2])
def test_two_nodes_down_gives_503_not_404(cluster, client, alive):
    for node in range(3):
        if node != alive:
            cluster.nodes[node].kill()
    lost = (alive + 1) % 3  # The shard whose copies are on the other two nodes.
    for shard in range(3):
        expected = 503 if shard == lost else 404
        assert client.get(f"/kv/{key_in(shard, 'missing')}").status_code == expected
        assert client.put(f"/kv/{key_in(shard)}", json={"value": "x"}).status_code == 503
        assert client.delete(f"/kv/{key_in(shard)}").status_code == 503

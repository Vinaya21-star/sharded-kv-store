import httpx
from helpers import AWKWARD_KEYS, key_in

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


def test_dead_node_gives_503_not_404(cluster, client):
    dead, alive = key_in(0), key_in(1)
    cluster.nodes[0].kill()
    assert client.get(f"/kv/{dead}").status_code == 503
    assert client.put(f"/kv/{dead}", json={"value": "x"}).status_code == 503
    assert client.delete(f"/kv/{dead}").status_code == 503
    assert client.put(f"/kv/{alive}", json={"value": "x"}).status_code == 200

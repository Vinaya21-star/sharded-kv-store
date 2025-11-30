import httpx
import pytest
from helpers import AWKWARD_KEYS

from cluster import Server
from keys import key_url


@pytest.fixture(scope="module")
def server(tmp_path_factory):
    data = tmp_path_factory.mktemp("node")
    server = Server("node.py", {"NODE_ID": "0", "DATA_DIR": str(data)}, data / "node.log")
    try:
        server.start()
        yield server
    finally:
        server.kill()


@pytest.fixture
def client(server):
    with httpx.Client(base_url=server.url) as client:
        yield client


def test_put_get_delete(client):
    assert client.get("/kv/a").status_code == 404
    assert client.put("/kv/a", json={"value": "1"}).status_code == 200
    assert client.put("/kv/a", json={"value": "2"}).status_code == 200
    assert client.get("/kv/a").json()["value"] == "2"
    assert client.delete("/kv/a").status_code == 200
    assert client.get("/kv/a").status_code == 404
    assert client.delete("/kv/a").status_code == 404


def test_versions_keep_counting_through_a_delete(client):
    assert client.put("/kv/v", json={"value": "1"}).json()["version"] == 1
    assert client.put("/kv/v", json={"value": "1"}).json()["version"] == 2
    assert client.delete("/kv/v").json()["version"] == 3
    # Starting again from 1 would lose to an old copy that still has version 2.
    assert client.put("/kv/v", json={"value": "back"}).json()["version"] == 4
    assert client.get("/kv/v").json() == {"key": "v", "value": "back", "version": 4}


def test_data_survives_being_killed(server, client):
    assert client.put("/kv/a", json={"value": "kept"}).status_code == 200
    server.kill()
    server.start()
    assert client.get("/kv/a").json()["value"] == "kept"


@pytest.mark.parametrize("key", AWKWARD_KEYS)
def test_awkward_keys_stay_distinct(client, key):
    client.put(key_url("other"), json={"value": "other"})
    assert client.put(key_url(key), json={"value": f"value of {key}"}).status_code == 200
    assert client.get(key_url(key)).json()["value"] == f"value of {key}"
    assert client.delete(key_url(key)).status_code == 200
    assert client.get(key_url(key)).status_code == 404
    assert client.get(key_url("other")).json()["value"] == "other"


@pytest.mark.parametrize("path", ["/kv/", "/kv/%FF"])
def test_bad_keys_are_refused(client, path):
    assert client.put(path, json={"value": "x"}).status_code == 400
    assert client.get(path).status_code == 400


@pytest.mark.parametrize(
    "body", [b"", b"[]", b'{"value": 1}', b'{"value": "\\ud800"}', b'{"value": "' + b"x" * 65_537 + b'"}']
)
def test_bad_values_are_refused(client, body):
    reply = client.put("/kv/bad", content=body, headers={"content-type": "application/json"})
    assert reply.status_code == 422
    assert client.get("/kv/bad").status_code == 404

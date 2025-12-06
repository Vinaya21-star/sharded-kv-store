"""A node on its own terms: these tests talk straight to shard 0's primary."""

import httpx
import pytest
from helpers import key_in

KEY = "/kv/" + key_in(0, "node-test")


@pytest.fixture
def client(shared_cluster):
    with httpx.Client(base_url=shared_cluster.nodes[0].url) as client:
        yield client


def test_put_get_delete(client):
    assert client.get(KEY).status_code == 404
    assert client.put(KEY, json={"value": "1"}).status_code == 200
    assert client.put(KEY, json={"value": "2"}).status_code == 200
    assert client.get(KEY).json()["value"] == "2"
    assert client.delete(KEY).status_code == 200
    assert client.get(KEY).status_code == 404
    assert client.delete(KEY).status_code == 404


def test_versions_keep_counting_through_a_delete(client):
    path = "/kv/" + key_in(0, "versions")
    assert client.put(path, json={"value": "1"}).json()["version"] == 1
    assert client.put(path, json={"value": "1"}).json()["version"] == 2
    assert client.delete(path).json()["version"] == 3
    # Starting again from 1 would lose to an old copy that still has version 2.
    assert client.put(path, json={"value": "back"}).json()["version"] == 4
    assert client.get(path).json()["value"] == "back"


@pytest.mark.parametrize("path", ["/kv/", "/kv/%FF"])
def test_bad_keys_are_refused(client, path):
    assert client.put(path, json={"value": "x"}).status_code == 400
    assert client.get(path).status_code == 400


@pytest.mark.parametrize(
    "body",
    [
        b"",
        b"[]",
        b'{"value": 1}',
        b'{"value": "\\ud800"}',  # Half a character: can't be written as UTF-8.
        b'{"value": "' + b"x" * 65_537 + b'"}',
    ],
)
def test_bad_values_are_refused(client, body):
    path = "/kv/" + key_in(0, "bad")
    reply = client.put(path, content=body, headers={"content-type": "application/json"})
    assert reply.status_code == 422
    assert client.get(path).status_code == 404


def test_data_survives_being_killed(cluster):
    node, path = cluster.nodes[0], "/kv/" + key_in(0)
    assert httpx.put(node.url + path, json={"value": "kept"}).status_code == 200
    node.kill()
    node.start()
    cluster.wait_ready()
    assert httpx.get(node.url + path).json()["value"] == "kept"

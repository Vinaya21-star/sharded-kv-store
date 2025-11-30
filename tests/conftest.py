import httpx
import pytest

from cluster import ProcessCluster


@pytest.fixture
def cluster(tmp_path):
    cluster = ProcessCluster(tmp_path)
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.close()


@pytest.fixture(scope="module")
def shared_cluster(tmp_path_factory):
    """One healthy cluster for all the tests in a file that don't break it."""
    cluster = ProcessCluster(tmp_path_factory.mktemp("cluster"))
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.close()


@pytest.fixture
def client(cluster):
    """Talks to the router, like a real client."""
    with httpx.Client(base_url=cluster.router.url, timeout=10) as client:
        yield client

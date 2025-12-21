from collections import Counter

import httpx
import pytest

from cluster import ProcessCluster

totals = pytest.StashKey[Counter]()


def pytest_addoption(parser):
    parser.addoption(
        "--rounds", type=int, default=9, help="how many times the failure test breaks a node"
    )


def pytest_configure(config):
    config.stash[totals] = Counter()


@pytest.fixture
def total(request) -> Counter:
    """Numbers to print at the end of the test run."""
    return request.config.stash[totals]


def pytest_terminal_summary(terminalreporter, config):
    for name, number in config.stash[totals].items():
        terminalreporter.write_line(f"{name}: {number}")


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

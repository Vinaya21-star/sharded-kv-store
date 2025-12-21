from collections import Counter

import httpx
import pytest

from cluster import Cluster, ProcessCluster
from compose_cluster import ComposeCluster

totals = pytest.StashKey[Counter]()


def pytest_addoption(parser):
    parser.addoption(
        "--rounds", type=int, default=9, help="how many times the failure test breaks a node"
    )
    parser.addoption(
        "--backend", choices=["process", "compose"], default="process",
        help="run the servers as local processes or in Docker Compose",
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


def new_cluster(config, data_dir) -> Cluster:
    if config.getoption("backend") == "compose":
        return ComposeCluster()
    return ProcessCluster(data_dir)


@pytest.fixture
def cluster(request, tmp_path):
    cluster = new_cluster(request.config, tmp_path)
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.close()


@pytest.fixture(scope="module")
def shared_cluster(request, tmp_path_factory):
    """One cluster for all the tests in a file that leave it working."""
    cluster = new_cluster(request.config, tmp_path_factory.mktemp("cluster"))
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

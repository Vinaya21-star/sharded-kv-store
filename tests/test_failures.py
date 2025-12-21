"""Nodes fail while clients keep writing, and no confirmed write may be lost.

Each round breaks one node of a running cluster, checks everything, brings the
node back, and checks everything again. All rounds use the same cluster, so
the damage of one round is still there for the next.
"""

import random
from concurrent.futures import ThreadPoolExecutor
from threading import Event, Thread

import httpx
import pytest
from helpers import both_copies, keys_in

from cluster import wait_until

# How a node can fail: (what happens to it, how it comes back).
FAILURES = {
    "killed": ("kill", "start"),  # SIGKILL: gone in the middle of anything.
    "stopped": ("stop", "start"),  # SIGTERM: finishes what it is doing.
    "hung": ("pause", "resume"),  # Accepts connections but never answers.
}


def pytest_generate_tests(metafunc):
    if "failure" in metafunc.fixturenames:
        # Every failure on every node comes up once in nine rounds.
        cases = [(node, failure) for failure in FAILURES for node in range(3)]
        rounds = [cases[i % len(cases)] for i in range(metafunc.config.getoption("rounds"))]
        ids = [f"round{i + 1}-node{node}-{failure}" for i, (node, failure) in enumerate(rounds)]
        metafunc.parametrize("node,failure", rounds, ids=ids)


class Writer(Thread):
    """A client that writes to its own keys and remembers what it was told."""

    def __init__(self, url: str, shard: int, number: int):
        super().__init__()
        self.client = httpx.Client(base_url=url, timeout=10)
        self.random = random.Random(number)
        self.name = f"writer{number}"
        # For each key, the values it may have now: the last confirmed one, and
        # any tried after that with no confirmation. None means deleted.
        self.possible = {key: [None] for key in keys_in(shard, 20, self.name)}
        self.confirmed = 0
        self.refused = 0
        self.problems: list[str] = []
        self.finished = Event()

    def run(self) -> None:
        try:
            while not self.finished.is_set():
                key = self.random.choice(list(self.possible))
                self.write(key)
                self.check(key)
        except Exception as error:
            self.problems.append(f"{self.name} crashed: {error!r}")
        finally:
            self.client.close()

    def write(self, key: str) -> None:
        value = f"{self.name}-{self.confirmed}-{self.refused}"
        if self.random.random() < 0.25:
            value = None
        # From here on the key may have this value, whatever we are told.
        self.possible[key].append(value)
        if value is None:
            status = self.client.delete(f"/kv/{key}").status_code
            if status == 404 and None in self.possible[key][:-1]:
                status = 200  # It was deleted already.
        else:
            status = self.client.put(f"/kv/{key}", json={"value": value}).status_code
        if status == 200:
            self.possible[key] = [value]
            self.confirmed += 1
        elif status == 503:
            self.refused += 1
        else:
            self.problems.append(f"write to {key} returned {status}")

    def check(self, key: str) -> None:
        """Read a key back. With at most one node down this must always work."""
        reply = self.client.get(f"/kv/{key}")
        value = reply.json()["value"] if reply.status_code == 200 else None
        if reply.status_code not in (200, 404) or value not in self.possible[key]:
            self.problems.append(
                f"{key} read as {reply.status_code} {value}, expected one of {self.possible[key]}"
            )


@pytest.fixture(scope="module")
def writers(shared_cluster):
    writers = [Writer(shared_cluster.router.url, number % 3, number) for number in range(6)]
    for writer in writers:
        writer.start()
    yield writers
    for writer in writers:
        writer.finished.set()
    for writer in writers:
        writer.join()


def confirmed(writers) -> list[int]:
    return [writer.confirmed for writer in writers]


def check_everything(cluster, writers) -> None:
    """Every key of every writer, not only those being written right now."""
    for writer in writers:
        assert writer.is_alive() or writer.problems
        assert writer.problems == []
    with httpx.Client(base_url=cluster.router.url, timeout=10) as client:

        def check(writer: Writer, key: str) -> None:
            before = list(writer.possible[key])
            reply = client.get(f"/kv/{key}")
            after = list(writer.possible[key])
            assert reply.status_code in (200, 404)
            value = reply.json()["value"] if reply.status_code == 200 else None
            # The writer is still running. If it touched the key meanwhile, it
            # checks the result itself.
            if before == after:
                assert value in before

        # In parallel, because each read waits out the timeout of a hung primary.
        with ThreadPoolExecutor(20) as pool:
            checks = [pool.submit(check, w, key) for w in writers for key in w.possible]
        for done in checks:
            done.result()


def test_no_confirmed_write_is_lost(shared_cluster, writers, node, failure, total):
    fail, recover = FAILURES[failure]
    start = confirmed(writers)
    wait_until(lambda: all(now > then for now, then in zip(confirmed(writers), start)))

    broken = shared_cluster.nodes[node]
    getattr(broken, fail)()
    refused = [writer.refused for writer in writers]
    # The shard without a copy on this node goes on, and the others notice.
    unaffected = (node + 1) % 3
    start = confirmed(writers)
    wait_until(
        lambda: all(
            writer.confirmed > start[i] + 10 if i % 3 == unaffected else writer.refused > refused[i]
            for i, writer in enumerate(writers)
        ),
        what="writes confirmed in one shard and refused in the others",
    )
    check_everything(shared_cluster, writers)

    getattr(broken, recover)()
    shared_cluster.wait_ready()
    start = confirmed(writers)
    wait_until(lambda: all(now > then for now, then in zip(confirmed(writers), start)))
    check_everything(shared_cluster, writers)
    total["node-failure rounds passed"] += 1


def test_both_copies_match_after_all_rounds(shared_cluster, writers, total):
    for writer in writers:
        writer.finished.set()
    for writer in writers:
        writer.join()
        assert writer.problems == []
    shared_cluster.wait_ready()
    copies = {}
    for shard in range(3):
        copies |= both_copies(shared_cluster, shard)
    for writer in writers:
        for key, possible in writer.possible.items():
            value = copies[key]["value"] if key in copies else None
            assert value in possible
    total["writes confirmed during the rounds"] = sum(confirmed(writers))
    total["writes refused during the rounds"] = sum(writer.refused for writer in writers)

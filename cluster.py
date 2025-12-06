"""Runs the servers as separate local processes, for tests and benchmarks."""

import os
import random
import shutil
import signal
import socket
import sqlite3
import subprocess
import sys
import time
from contextlib import contextmanager
from pathlib import Path

import httpx

from sharding import NODES

ROOT = Path(__file__).parent


def free_port() -> int:
    # Below the range Linux gives to outgoing connections (32768 and up), so
    # nothing borrows the port while a stopped server is waiting to restart.
    while True:
        port = random.randint(20_000, 30_000)
        with socket.socket() as probe:
            try:
                probe.bind(("127.0.0.1", port))
                return port
            except OSError:
                continue


def wait_until(condition, timeout: float = 15.0, what: str = "condition") -> None:
    deadline = time.monotonic() + timeout
    while not condition():
        if time.monotonic() > deadline:
            raise TimeoutError(f"{what} not met within {timeout} s")
        time.sleep(0.02)


class Server:
    """One server process that keeps its port and data across restarts."""

    def __init__(self, script: str, env: dict[str, str], log: Path):
        self.script = script
        self.port = free_port()
        self.url = f"http://127.0.0.1:{self.port}"
        self.env = os.environ | env | {"HOST": "127.0.0.1", "PORT": str(self.port)}
        self.log = log
        self.process: subprocess.Popen | None = None

    def start(self) -> None:
        self.launch()
        self.wait_for_answer()

    def launch(self) -> None:
        """Start without waiting, so that several can start at the same time."""
        assert self.process is None, "already running"
        command = [sys.executable, str(ROOT / self.script)]
        if shutil.which("setpriv"):
            # Ask Linux to kill the server if the test run itself is killed.
            command = ["setpriv", "--pdeathsig", "KILL", *command]
        with self.log.open("ab") as log:
            self.process = subprocess.Popen(command, env=self.env, stdout=log, stderr=log)

    def wait_for_answer(self) -> None:
        wait_until(self.answers, what=f"{self.script} on port {self.port} answering")

    def answers(self) -> bool:
        if self.process.poll() is not None:
            raise RuntimeError(f"{self.script} exited:\n{self.log.read_text()}")
        try:
            httpx.get(self.url + "/health", timeout=1.0)
            return True
        except httpx.HTTPError:
            return False

    def stop(self) -> None:
        """Ask the process to exit (SIGTERM), as `docker stop` does."""
        if self.process:
            self.process.terminate()
            self.process.wait(timeout=10)
            self.process = None

    def kill(self) -> None:
        """End the process at once (SIGKILL): it gets no chance to clean up."""
        if self.process:
            self.process.kill()
            self.process.wait(timeout=10)
            self.process = None

    def pause(self) -> None:
        """Freeze the process (SIGSTOP): it accepts connections but never answers."""
        self.process.send_signal(signal.SIGSTOP)

    def resume(self) -> None:
        self.process.send_signal(signal.SIGCONT)


class NodeServer(Server):
    """A node, with ways to reach into its database behind its back."""

    def __init__(self, number: int, data_dir: Path):
        node_dir = data_dir / f"node{number}"
        node_dir.mkdir(parents=True, exist_ok=True)
        self.database = node_dir / "node.db"
        env = {"NODE_ID": str(number), "DATA_DIR": str(node_dir)}
        super().__init__("node.py", env, data_dir / f"node{number}.log")

    def edit_database(self, sql: str, *values) -> None:
        """Change the data by hand. Only while the node is stopped."""
        db = sqlite3.connect(self.database, autocommit=True)
        db.execute(sql, values)
        db.close()

    @contextmanager
    def database_locked(self):
        """The node can still read its data, but saving anything has to wait."""
        db = sqlite3.connect(self.database, autocommit=True)
        db.execute("BEGIN IMMEDIATE")
        try:
            yield
        finally:
            db.close()


class ProcessCluster:
    """The router and three nodes, each a process with its own port and data."""

    def __init__(self, data_dir: Path):
        self.nodes = [NodeServer(number, data_dir) for number in range(NODES)]
        urls = ",".join(node.url for node in self.nodes)
        for node in self.nodes:
            node.env["NODE_URLS"] = urls
        self.router = Server("router.py", {"NODE_URLS": urls}, data_dir / "router.log")

    def start(self) -> None:
        """Start everything at once and wait until all shards take writes."""
        servers = [*self.nodes, self.router]
        for server in servers:
            server.launch()
        for server in servers:
            server.wait_for_answer()

        self.wait_ready()

    def wait_ready(self) -> None:
        wait_until(self.ready, what="every shard synced and writable")

    def ready(self) -> bool:
        for node in self.nodes:
            try:
                health = httpx.get(node.url + "/health", timeout=1.0).json()
            except httpx.HTTPError:
                return False
            shards = health["shards"].values()
            if not health["ready"]:
                return False
            if not all(shard["writable"] for shard in shards if shard["role"] == "primary"):
                return False
        return True

    def close(self) -> None:
        for server in [self.router, *self.nodes]:
            server.kill()

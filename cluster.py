"""Runs the servers as separate local processes, for tests and benchmarks."""

import os
import random
import shutil
import socket
import subprocess
import sys
import time
from pathlib import Path

import httpx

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
        command = [sys.executable, str(ROOT / self.script)]
        if shutil.which("setpriv"):
            # Ask Linux to kill the server if the test run itself is killed.
            command = ["setpriv", "--pdeathsig", "KILL", *command]
        with self.log.open("ab") as log:
            self.process = subprocess.Popen(command, env=self.env, stdout=log, stderr=log)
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

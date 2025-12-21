"""Runs a cluster for the failure tests in Docker Compose.

NOT RUN YET: this was written where Docker wasn't available. The commands were
only checked against `docker compose --help` and a stand-in for docker.
"""

import os
import subprocess
from types import SimpleNamespace

import httpx

from cluster import ROOT, Cluster, DatabaseAccess, free_port, wait_until
from sharding import NODES


class Compose:
    """Runs docker compose commands for one test cluster."""

    def __init__(self):
        self.ports = {"KV_PORT": free_port()}
        self.ports |= {f"NODE{number}_PORT": free_port() for number in range(NODES)}
        # Its own project name, so the containers and volumes of a normal
        # `docker compose up` are never touched.
        self.prefix = [
            "docker", "compose", "--project-name", "sharded-kv-test",
            "--file", str(ROOT / "docker-compose.yml"),
            "--file", str(ROOT / "docker-compose.test.yml"),
        ]
        # docker-compose*.yml take the ports from here.
        os.environ.update({name: str(port) for name, port in self.ports.items()})

    def run(self, *arguments: str, check: bool = True) -> None:
        subprocess.run([*self.prefix, *arguments], check=check, stdin=subprocess.DEVNULL)


class ComposeNode(DatabaseAccess):
    database = "/data/node.db"

    def __init__(self, compose: Compose, number: int):
        self.compose = compose
        self.service = f"node{number}"
        self.url = f"http://127.0.0.1:{compose.ports[f'NODE{number}_PORT']}"

    def launch(self) -> None:
        self.compose.run("start", self.service)

    def start(self) -> None:
        self.launch()
        wait_until(self.answers, timeout=30, what=f"{self.service} answering")

    def answers(self) -> bool:
        try:
            httpx.get(self.url + "/health", timeout=1.0)
            return True
        except httpx.HTTPError:
            return False

    def stop(self) -> None:
        self.compose.run("stop", self.service)

    def kill(self) -> None:
        self.compose.run("kill", self.service)  # SIGKILL

    def pause(self) -> None:
        self.compose.run("pause", self.service)

    def resume(self) -> None:
        self.compose.run("unpause", self.service)

    def edit_command(self) -> list[str]:
        # The container is stopped, so mount its volume in a temporary one.
        return [*self.compose.prefix, "run", "--rm", "--no-deps", "-T", self.service, "python"]

    def lock_command(self) -> list[str]:
        return [*self.compose.prefix, "exec", "-T", self.service, "python"]


class ComposeCluster(Cluster):
    def __init__(self):
        self.compose = Compose()
        self.nodes = [ComposeNode(self.compose, number) for number in range(NODES)]
        self.router = SimpleNamespace(url=f"http://127.0.0.1:{self.compose.ports['KV_PORT']}")

    def start(self) -> None:
        self.compose.run("up", "--build", "--detach")
        self.wait_ready()
        wait_until(self.router_answers, timeout=30, what="the router answering")

    def router_answers(self) -> bool:
        try:
            return httpx.get(self.router.url + "/health", timeout=1.0).status_code == 200
        except httpx.HTTPError:
            return False

    def close(self) -> None:
        # A paused container can't be stopped. Fails if none is paused: ignore.
        self.compose.run("unpause", check=False)
        self.compose.run("down", "--volumes", "--timeout", "3")

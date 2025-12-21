"""Checks which docker commands the Compose backend would run, without Docker.

A script called "docker" writes down its arguments. This can't show that the
containers work, only that the harness asks for the right things.
"""

import subprocess

import pytest

from compose_cluster import Compose, ComposeNode


@pytest.fixture
def docker_calls(tmp_path, monkeypatch):
    log = tmp_path / "calls"
    log.touch()
    fake = tmp_path / "docker"
    fake.write_text(f'#!/bin/sh\nfor a; do printf "%s\\n" "$a"; done >> {log}\necho locked\n')
    fake.chmod(0o755)
    monkeypatch.setenv("PATH", str(tmp_path), prepend=":")
    for name in ("KV_PORT", "NODE0_PORT", "NODE1_PORT", "NODE2_PORT"):
        monkeypatch.setenv(name, "")  # Put back whatever Compose() sets.
    return lambda: log.read_text().splitlines()


@pytest.mark.parametrize(
    "action,command",
    [("launch", "start"), ("stop", "stop"), ("kill", "kill"), ("pause", "pause"), ("resume", "unpause")],
)
def test_each_failure_is_one_command_for_one_node(docker_calls, action, command):
    compose = Compose()
    getattr(ComposeNode(compose, 1), action)()
    assert docker_calls() == [*compose.prefix[1:], command, "node1"]
    assert "sharded-kv-test" in compose.prefix


def test_database_is_edited_in_a_temporary_container(docker_calls):
    ComposeNode(Compose(), 2).edit_database("DELETE FROM entries WHERE key = ?", "a b")
    calls = docker_calls()
    assert [*calls[calls.index("run") :][:6]] == ["run", "--rm", "--no-deps", "-T", "node2", "python"]
    assert calls[-3:] == ["/data/node.db", "DELETE FROM entries WHERE key = ?", "a b"]


def test_database_is_locked_inside_the_running_container(docker_calls):
    with ComposeNode(Compose(), 0).database_locked():
        calls = docker_calls()
    assert [*calls[calls.index("exec") :][:4]] == ["exec", "-T", "node0", "python"]


def test_compose_files_are_valid():
    """The real docker, if there is one. Reading the files needs no daemon."""
    try:
        subprocess.run(["docker", "compose", "version"], check=True, capture_output=True)
    except (FileNotFoundError, subprocess.CalledProcessError):
        pytest.skip("docker compose is not installed")
    compose = Compose()
    result = subprocess.run([*compose.prefix, "config"], check=True, capture_output=True, text=True)
    assert result.stderr == ""
    for port in compose.ports.values():
        assert f'published: "{port}"' in result.stdout

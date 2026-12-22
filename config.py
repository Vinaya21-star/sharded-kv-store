"""Settings shared by the router and the nodes."""

import os


def node_urls() -> list[str]:
    """Where each node answers, in node order."""
    default = "http://node0:8000,http://node1:8000,http://node2:8000"
    return os.environ.get("NODE_URLS", default).split(",")


def listen_address() -> dict:
    return {
        "host": os.environ.get("HOST", "127.0.0.1"),
        "port": int(os.environ.get("PORT", "8000")),
    }

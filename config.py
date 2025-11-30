"""Settings shared by the router and the nodes."""

import os

import uvicorn
from fastapi import FastAPI

# How long a node waits for another node.
NODE_TIMEOUT = 1.0
# The router waits a little longer, so when a replica hangs the client gets the
# primary's own explanation instead of a bare timeout.
ROUTER_TIMEOUT = 1.5


def node_urls() -> list[str]:
    """Where each node answers, in node order."""
    default = "http://node0:8000,http://node1:8000,http://node2:8000"
    return os.environ.get("NODE_URLS", default).split(",")


def serve(app: FastAPI) -> None:
    uvicorn.run(
        app,
        host=os.environ.get("HOST", "127.0.0.1"),
        port=int(os.environ.get("PORT", "8000")),
        access_log=False,
        # httpx drops idle connections after 5 s. The server must keep them for
        # longer, or it could close one just as a request is being sent on it,
        # which would look like a failed node.
        timeout_keep_alive=30,
        timeout_graceful_shutdown=2,
    )

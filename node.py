"""A storage node: the HTTP interface to its two shards."""

import os
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Annotated

from fastapi import FastAPI, Header, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from config import node_urls, serve
from keys import key_from_request
from replication import Node, Replicate
from store import Entry


class PutBody(BaseModel):
    value: str = Field(max_length=65_536)


# When the router stops waiting, in seconds since 1970.
Deadline = Annotated[float | None, Header(alias="x-deadline")]


def create_app(node_id: int, data_dir: Path, urls: list[str]) -> FastAPI:
    # Every handler is async and calls SQLite directly, so all of them run on
    # one thread. That blocks the node for the length of a disk write, which is
    # the price for needing no locks around the store.
    @asynccontextmanager
    async def lifespan(app: FastAPI):
        app.state.node = Node(node_id, data_dir, urls)
        yield
        await app.state.node.close()

    app = FastAPI(lifespan=lifespan)

    @app.exception_handler(RequestValidationError)
    async def bad_body(request: Request, error: RequestValidationError):
        # The default reply repeats the input, which fails if the input is text
        # that can't be written as UTF-8.
        return JSONResponse({"detail": [e["msg"] for e in error.errors()]}, status_code=422)

    @app.get("/kv/{key:path}")
    async def get(request: Request):
        entry = app.state.node.read(key_from_request(request))
        return {"key": entry.key, "value": entry.value, "version": entry.version}

    @app.put("/kv/{key:path}")
    async def put(request: Request, body: PutBody, deadline: Deadline = None):
        entry = await app.state.node.write(key_from_request(request), body.value, deadline)
        return {"key": entry.key, "version": entry.version}

    @app.delete("/kv/{key:path}")
    async def delete(request: Request, deadline: Deadline = None):
        entry = await app.state.node.write(key_from_request(request), None, deadline)
        return {"key": entry.key, "version": entry.version}

    @app.post("/replicate")
    async def replicate(message: Replicate):
        app.state.node.receive(message)
        return {"version": message.entry.version}

    @app.post("/shard/{number}/epoch")
    async def start_epoch(number: int):
        return {"epoch": app.state.node.start_epoch(number)}

    @app.get("/shard/{number}/dump")
    async def dump(number: int, after: str = "") -> list[Entry]:
        return app.state.node.dump(number, after)

    @app.get("/health")
    async def health():
        state = app.state.node.health()
        return JSONResponse(state, status_code=200 if state["ready"] else 503)

    return app


def main() -> None:
    node_id = int(os.environ["NODE_ID"])
    data_dir = Path(os.environ.get("DATA_DIR", "/data"))
    serve(create_app(node_id, data_dir, node_urls()))


if __name__ == "__main__":
    main()

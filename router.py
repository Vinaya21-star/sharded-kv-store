"""The router: sends writes to a key's primary, and reads to either copy."""

import time
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI, HTTPException, Request, Response

from config import ROUTER_TIMEOUT, node_urls, serve
from keys import key_from_request, key_url
from sharding import primary_of, replica_of, shard_of


def passed_on(reply: httpx.Response) -> Response:
    return Response(reply.content, reply.status_code, media_type="application/json")


def create_app(urls: list[str]) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app: FastAPI):
        # One client per node, so requests stuck on a hung node can't use up
        # the connections the other nodes need.
        # trust_env=False: never send this traffic through an HTTP_PROXY.
        app.state.nodes = [
            httpx.AsyncClient(base_url=url, timeout=ROUTER_TIMEOUT, trust_env=False) for url in urls
        ]
        yield
        for client in app.state.nodes:
            await client.aclose()

    app = FastAPI(lifespan=lifespan)

    async def forward(node: int, request: Request, key: str) -> httpx.Response | None:
        """Pass the request on. None means the node gave no answer at all."""
        try:
            reply = await app.state.nodes[node].request(
                request.method,
                key_url(key),
                content=await request.body(),
                headers={
                    "content-type": "application/json",
                    # After this we have told the client that the write failed.
                    "x-deadline": str(time.time() + ROUTER_TIMEOUT),
                },
            )
        except httpx.HTTPError:
            return None
        return reply

    @app.get("/kv/{key:path}")
    async def read(request: Request):
        key = key_from_request(request)
        shard = shard_of(key)
        for node in (primary_of(shard), replica_of(shard)):
            reply = await forward(node, request, key)
            # Only a node that has the shard and is ready says 200 or 404.
            # Anything else means "can't check", so ask the other copy. Every
            # confirmed write is on both.
            if reply is not None and reply.status_code in (200, 404):
                return passed_on(reply)
        raise HTTPException(503, f"shard {shard}: no copy can be read right now")

    @app.api_route("/kv/{key:path}", methods=["PUT", "DELETE"])
    async def write(request: Request):
        key = key_from_request(request)
        shard = shard_of(key)
        reply = await forward(primary_of(shard), request, key)
        if reply is None:
            raise HTTPException(503, f"shard {shard}: the primary did not answer")
        # 422 is a bad value and 503 carries the node's reason. Anything else,
        # such as a 500, is a node that couldn't do its job.
        if reply.status_code not in (200, 404, 422, 503):
            raise HTTPException(503, f"shard {shard}: the primary failed ({reply.status_code})")
        return passed_on(reply)

    @app.get("/health")
    async def health():
        return {"router": "ok"}

    return app


if __name__ == "__main__":
    serve(create_app(node_urls()))

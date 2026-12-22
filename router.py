"""The router: sends each client request to the node that holds the key."""

from contextlib import asynccontextmanager

import httpx
import uvicorn
from fastapi import FastAPI, HTTPException, Request, Response

from config import listen_address, node_urls
from keys import key_from_request, key_url
from sharding import primary_of, shard_of

NODE_TIMEOUT = 1.0


def create_app(urls: list[str]) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app: FastAPI):
        # One client per node, so requests stuck on a hung node can't use up
        # the connections the other nodes need.
        # trust_env=False: never send this traffic through an HTTP_PROXY.
        app.state.nodes = [
            httpx.AsyncClient(base_url=url, timeout=NODE_TIMEOUT, trust_env=False) for url in urls
        ]
        yield
        for client in app.state.nodes:
            await client.aclose()

    app = FastAPI(lifespan=lifespan)

    async def forward(node: int, request: Request, key: str) -> httpx.Response | None:
        """Pass the request on. None means we got no usable answer."""
        try:
            reply = await app.state.nodes[node].request(
                request.method,
                key_url(key),
                content=await request.body(),
                headers={"content-type": "application/json"},
            )
        except httpx.HTTPError:
            return None
        # A 5xx says the node couldn't do its job. That is never "not found".
        return reply if reply.status_code < 500 else None

    @app.api_route("/kv/{key:path}", methods=["GET", "PUT", "DELETE"])
    async def handle(request: Request):
        key = key_from_request(request)
        shard = shard_of(key)
        reply = await forward(primary_of(shard), request, key)
        if reply is None:
            raise HTTPException(503, f"shard {shard} is unavailable")
        return Response(reply.content, reply.status_code, media_type="application/json")

    @app.get("/health")
    async def health():
        return {"router": "ok"}

    return app


if __name__ == "__main__":
    uvicorn.run(create_app(node_urls()), **listen_address(), access_log=False)

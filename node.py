"""A storage node: keeps entries in SQLite and serves them over HTTP."""

import os
from contextlib import asynccontextmanager
from pathlib import Path

import uvicorn
from fastapi import FastAPI, HTTPException, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from keys import key_from_request
from store import Store


class PutBody(BaseModel):
    value: str = Field(max_length=65_536)


def create_app(node_id: int, data_dir: Path) -> FastAPI:
    # Handlers are async and call SQLite directly, so they all run on one
    # thread and the store needs no locking of its own.
    @asynccontextmanager
    async def lifespan(app: FastAPI):
        app.state.store = Store(data_dir / "node.db")
        yield
        app.state.store.close()

    app = FastAPI(lifespan=lifespan)

    @app.exception_handler(RequestValidationError)
    async def bad_body(request: Request, error: RequestValidationError):
        # The default reply repeats the input, which fails if the input is text
        # that can't be written as UTF-8.
        return JSONResponse({"detail": [e["msg"] for e in error.errors()]}, status_code=422)

    @app.get("/kv/{key:path}")
    async def get(request: Request):
        key = key_from_request(request)
        value = app.state.store.get(key)
        if value is None:
            raise HTTPException(404, "no such key")
        return {"key": key, "value": value}

    @app.put("/kv/{key:path}")
    async def put(request: Request, body: PutBody):
        key = key_from_request(request)
        app.state.store.put(key, body.value)
        return {"key": key}

    @app.delete("/kv/{key:path}")
    async def delete(request: Request):
        key = key_from_request(request)
        if not app.state.store.delete(key):
            raise HTTPException(404, "no such key")
        return {"key": key}

    @app.get("/health")
    async def health():
        return {"node": node_id}

    return app


if __name__ == "__main__":
    uvicorn.run(
        create_app(int(os.environ["NODE_ID"]), Path(os.environ.get("DATA_DIR", "/data"))),
        host=os.environ.get("HOST", "127.0.0.1"),
        port=int(os.environ.get("PORT", "8000")),
        access_log=False,
    )

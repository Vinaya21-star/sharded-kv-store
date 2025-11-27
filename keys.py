"""Carrying any text key safely inside a URL path."""

from urllib.parse import quote, unquote_to_bytes

from fastapi import HTTPException, Request

PREFIX = "/kv/"


def key_url(key: str) -> str:
    """The path for a key, with everything special (including "/") escaped."""
    if key in (".", ".."):
        # quote() leaves dots alone, and HTTP clients then resolve "/kv/.." as
        # "go up one level" and ask for a different path.
        return PREFIX + key.replace(".", "%2E")
    return PREFIX + quote(key, safe="")


def key_from_request(request: Request) -> str:
    """Decode the key from the path exactly as the client sent it.

    The server's own decoding replaces bytes that aren't UTF-8 with U+FFFD, so
    two different bad keys would silently become the same key. Refuse instead.
    """
    raw = request.scope["raw_path"].removeprefix(PREFIX.encode())
    try:
        key = unquote_to_bytes(raw).decode("utf-8")
    except UnicodeDecodeError:
        raise HTTPException(400, "key is not valid UTF-8") from None
    if not key:
        raise HTTPException(400, "key must not be empty")
    return key

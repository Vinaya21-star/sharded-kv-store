"""What a node does with its two shards: keeping both copies the same."""

import asyncio
from pathlib import Path

import httpx
from fastapi import HTTPException

from config import NODE_TIMEOUT
from sharding import NODES, primary_of, replica_of, shard_of
from store import Entry, Store


class Shard:
    """This node's view of one shard it holds."""

    def __init__(self, number: int):
        self.number = number
        # Held by the primary for a whole write, including the wait for the
        # replica, so writes to a shard happen strictly one after another.
        # Handlers that answer another node never take it. If they did, two
        # nodes calling each other could each wait for the other's lock.
        self.lock = asyncio.Lock()
        # Only matters on the primary. False means "needs sync".
        self.writable = True


class Node:
    """All methods run on one event loop. Code between two awaits can't be
    interrupted, so a check followed by a store call is atomic."""

    def __init__(self, node_id: int, data_dir: Path, urls: list[str]):
        self.id = node_id
        self.store = Store(data_dir / "node.db")
        self.shards = {
            number: Shard(number)
            for number in range(NODES)
            if node_id in (primary_of(number), replica_of(number))
        }
        # trust_env=False: never send this traffic through an HTTP_PROXY.
        self.peers = [
            httpx.AsyncClient(base_url=url, timeout=NODE_TIMEOUT, trust_env=False) for url in urls
        ]

    async def close(self) -> None:
        for peer in self.peers:
            await peer.aclose()
        self.store.close()

    def shard_for(self, key: str) -> Shard:
        number = shard_of(key)
        if number not in self.shards:
            raise HTTPException(421, f"node {self.id} has no copy of shard {number}")
        return self.shards[number]

    def read(self, key: str) -> Entry:
        self.shard_for(key)
        entry = self.store.get(key)
        if entry is None or entry.deleted:
            raise HTTPException(404, "no such key")
        return entry

    async def write(self, key: str, value: str | None) -> Entry:
        """Save a new value, or a delete if value is None, on both copies."""
        shard = self.shard_for(key)
        if primary_of(shard.number) != self.id:
            raise HTTPException(421, f"node {self.id} is not the primary of shard {shard.number}")
        async with shard.lock:
            # Checked inside the lock: the write before us may have failed.
            if not shard.writable:
                raise HTTPException(503, f"shard {shard.number} needs sync, writes are refused")
            current = self.store.get(key)
            if value is None and (current is None or current.deleted):
                raise HTTPException(404, "no such key")
            version = current.version + 1 if current else 1
            entry = Entry(key=key, version=version, value=value, deleted=value is None)
            try:
                await self.send_to_replica(shard, entry)
                self.store.apply(entry)
            except BaseException as error:
                # The replica may or may not have saved this version. Using the
                # number again for another value could leave two different
                # values with the same version, so stop until we have synced.
                # BaseException: this must also hold if the request is cancelled.
                shard.writable = False
                if isinstance(error, httpx.HTTPError):
                    raise HTTPException(
                        503, f"shard {shard.number}: the replica did not confirm the write"
                    ) from error
                raise
            return entry

    async def send_to_replica(self, shard: Shard, entry: Entry) -> None:
        replica = self.peers[replica_of(shard.number)]
        reply = await replica.post("/replicate", json=entry.model_dump())
        reply.raise_for_status()

    def receive(self, entry: Entry) -> None:
        """The replica's side of a write."""
        shard = self.shard_for(entry.key)
        if replica_of(shard.number) != self.id:
            raise HTTPException(421, f"node {self.id} is not the replica of shard {shard.number}")
        self.store.apply(entry)  # Ignores a repeated entry, or an old one arriving late.
        # Confirm only if we now hold exactly this entry. A repeat is fine. With
        # an old entry, saying yes would hide that the copies differ.
        if self.store.get(entry.key) != entry:
            raise HTTPException(409, "this copy has a different or newer entry")

    def dump(self, number: int, after: str) -> list[Entry]:
        """One page of this node's copy of a shard, exactly as it is stored."""
        if number not in self.shards:
            raise HTTPException(421, f"node {self.id} has no copy of shard {number}")
        return self.store.page(number, after)

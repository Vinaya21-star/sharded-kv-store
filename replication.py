"""What a node does with its two shards: keeping both copies the same."""

import asyncio
import logging
from collections.abc import AsyncIterator
from pathlib import Path

import httpx
from fastapi import HTTPException

from config import NODE_TIMEOUT
from sharding import NODES, primary_of, replica_of, shard_of
from store import Entry, Store

SYNC_RETRY_SECONDS = 0.25

# uvicorn's logger, so these lines appear in the node's normal output.
log = logging.getLogger("uvicorn.error")


class Shard:
    """This node's view of one shard it holds."""

    def __init__(self, number: int):
        self.number = number
        # Held by the primary for a whole write, including the wait for the
        # replica, so writes to a shard happen strictly one after another.
        # Handlers that answer another node never take it. If they did, two
        # nodes calling each other could each wait for the other's lock.
        self.lock = asyncio.Lock()
        # Both flags start False, so a restarted node always syncs before it
        # serves. That is also why "needs sync" doesn't have to be saved.
        #
        # synced: this copy has caught up since startup, so it can be read.
        self.synced = False
        # writable: only used on the primary. False means "needs sync". A write
        # that fails clears this but not synced: the primary still has every
        # confirmed write, so reads go on.
        self.writable = False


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
        self.sync_tasks = [asyncio.create_task(self.keep_synced(s)) for s in self.shards.values()]

    async def close(self) -> None:
        for task in self.sync_tasks:
            task.cancel()
        await asyncio.gather(*self.sync_tasks, return_exceptions=True)
        for peer in self.peers:
            await peer.aclose()
        self.store.close()

    def shard_for(self, key: str) -> Shard:
        number = shard_of(key)
        if number not in self.shards:
            raise HTTPException(421, f"node {self.id} has no copy of shard {number}")
        return self.shards[number]

    def is_primary(self, shard: Shard) -> bool:
        return primary_of(shard.number) == self.id

    def health(self) -> dict:
        return {
            "node": self.id,
            "ready": all(shard.synced for shard in self.shards.values()),
            "shards": {
                shard.number: {
                    "role": "primary" if self.is_primary(shard) else "replica",
                    "synced": shard.synced,
                    "writable": shard.writable,
                }
                for shard in self.shards.values()
            },
        }

    def read(self, key: str) -> Entry:
        shard = self.shard_for(key)
        if not shard.synced:
            raise HTTPException(503, f"node {self.id} has not synced shard {shard.number} yet")
        entry = self.store.get(key)
        if entry is None or entry.deleted:
            raise HTTPException(404, "no such key")
        return entry

    async def write(self, key: str, value: str | None) -> Entry:
        """Save a new value, or a delete if value is None, on both copies."""
        shard = self.shard_for(key)
        if not self.is_primary(shard):
            raise HTTPException(421, f"node {self.id} is not the primary of shard {shard.number}")
        # Checked twice: here so that writes are refused at once during a sync,
        # which holds the lock, and again inside because the write before us may
        # have failed while we waited.
        self.check_writable(shard)
        async with shard.lock:
            self.check_writable(shard)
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

    def check_writable(self, shard: Shard) -> None:
        if not shard.writable:
            raise HTTPException(503, f"shard {shard.number} needs sync, writes are refused")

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
        """One page of this node's copy of a shard, exactly as it is stored.

        Works before this node has synced: when all nodes start together, each
        is waiting for another one's dump.
        """
        if number not in self.shards:
            raise HTTPException(421, f"node {self.id} has no copy of shard {number}")
        return self.store.page(number, after)

    async def keep_synced(self, shard: Shard) -> None:
        """Runs for the node's whole life: syncs the shard whenever it needs it."""
        while True:
            if not (shard.writable if self.is_primary(shard) else shard.synced):
                try:
                    await self.sync(shard)
                    log.info("shard %d: synced", shard.number)
                except httpx.HTTPError as error:
                    log.info("shard %d: sync failed, will retry: %r", shard.number, error)
                except Exception:
                    # Without this loop the shard would stay unavailable for ever.
                    log.exception("shard %d: sync failed, will retry", shard.number)
            await asyncio.sleep(SYNC_RETRY_SECONDS)

    async def sync(self, shard: Shard) -> None:
        # On the primary the lock keeps writes out until both copies match. On
        # the replica nothing else takes it: entries that arrive from the
        # primary meanwhile are safe, because apply() only moves keys forward.
        async with shard.lock:
            if self.is_primary(shard):
                await self.sync_with_replica(shard)
                shard.writable = True
            else:
                # Taking what the primary has is enough. If this copy is ahead,
                # then the primary is in the middle of a write or needs sync
                # itself, and its own sync will fetch the entry.
                async for entry in self.entries_on(primary_of(shard.number), shard):
                    self.store.apply(entry)
            shard.synced = True

    async def sync_with_replica(self, shard: Shard) -> None:
        """Bring both copies to the higher version of every key."""
        replica_versions = {}
        async for entry in self.entries_on(replica_of(shard.number), shard):
            self.store.apply(entry)
            replica_versions[entry.key] = entry.version
        after = ""
        while page := self.store.page(shard.number, after):
            for entry in page:
                if entry.version > replica_versions.get(entry.key, 0):
                    await self.send_to_replica(shard, entry)
            after = page[-1].key
            await asyncio.sleep(0)  # Let waiting requests run between pages.

    async def entries_on(self, node: int, shard: Shard) -> AsyncIterator[Entry]:
        """Every entry of the shard on another node."""
        after = ""
        while True:
            reply = await self.peers[node].get(
                f"/shard/{shard.number}/dump", params={"after": after}
            )
            page = [Entry(**fields) for fields in reply.raise_for_status().json()]
            if not page:
                return
            for entry in page:
                yield entry
            after = page[-1].key

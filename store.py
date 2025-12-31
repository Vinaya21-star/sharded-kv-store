"""One node's data on disk, in SQLite."""

import sqlite3
from pathlib import Path

from pydantic import BaseModel, Field

from sharding import shard_of

# With values of up to 64 KiB, a page this size is still sent well within the
# timeout for one network call, however large the shard is.
PAGE_SIZE = 100


class Entry(BaseModel):
    """The latest known state of one key.

    A delete is an entry too, with deleted=True and no value. If deleting just
    removed the row, a node that was away would later bring the key back.
    """

    key: str
    version: int = Field(ge=1)
    value: str | None
    deleted: bool


class Store:
    def __init__(self, path: Path):
        # autocommit=True: every statement is its own transaction, so a write
        # is either completely on disk or not there at all.
        self.db = sqlite3.connect(path, autocommit=True)
        # A write-ahead log lets the tests read a node's file while it runs.
        # FULL makes every commit wait for the disk: we must not confirm a
        # write that a power cut could still take back.
        self.db.execute("PRAGMA journal_mode = WAL")
        self.db.execute("PRAGMA synchronous = FULL")
        self.db.execute(
            "CREATE TABLE IF NOT EXISTS entries ("
            " shard INTEGER NOT NULL, key TEXT NOT NULL, version INTEGER NOT NULL,"
            " value TEXT, deleted INTEGER NOT NULL,"
            " PRIMARY KEY (shard, key))"
        )
        self.db.execute(
            "CREATE TABLE IF NOT EXISTS epochs (shard INTEGER PRIMARY KEY, epoch INTEGER NOT NULL)"
        )

    def get(self, key: str) -> Entry | None:
        row = self.db.execute(
            "SELECT key, version, value, deleted FROM entries WHERE shard = ? AND key = ?",
            (shard_of(key), key),
        ).fetchone()
        return self._entry(row) if row else None

    def apply(self, entry: Entry) -> bool:
        """Save the entry if it is newer than what we have. Returns whether it was.

        Every change goes through here, so receiving an entry twice or an old
        one late can never move a key backwards.
        """
        cursor = self.db.execute(
            "INSERT INTO entries (shard, key, version, value, deleted) VALUES (?, ?, ?, ?, ?)"
            " ON CONFLICT (shard, key) DO UPDATE SET"
            " version = excluded.version, value = excluded.value, deleted = excluded.deleted"
            " WHERE excluded.version > entries.version",
            (shard_of(entry.key), entry.key, entry.version, entry.value, entry.deleted),
        )
        return cursor.rowcount > 0

    def apply_page(self, entries: list[Entry]) -> None:
        """Apply many entries but wait for the disk only once, at the end."""
        self.db.execute("BEGIN")
        try:
            for entry in entries:
                self.apply(entry)
            self.db.execute("COMMIT")
        except BaseException:
            self.db.execute("ROLLBACK")
            raise

    def page(self, shard: int, after: str) -> list[Entry]:
        """The next entries of a shard in key order, deleted ones included.

        Start with after="", then pass the last key of the page before. An
        empty page means the end.
        """
        rows = self.db.execute(
            "SELECT key, version, value, deleted FROM entries"
            " WHERE shard = ? AND key > ? ORDER BY key LIMIT ?",
            (shard, after, PAGE_SIZE),
        )
        return [self._entry(row) for row in rows]

    def epoch(self, shard: int) -> int:
        row = self.db.execute("SELECT epoch FROM epochs WHERE shard = ?", (shard,)).fetchone()
        return row[0] if row else 0

    def next_epoch(self, shard: int) -> int:
        self.db.execute(
            "INSERT INTO epochs (shard, epoch) VALUES (?, 1)"
            " ON CONFLICT (shard) DO UPDATE SET epoch = epoch + 1",
            (shard,),
        )
        return self.epoch(shard)

    @staticmethod
    def _entry(row: tuple) -> Entry:
        key, version, value, deleted = row
        return Entry(key=key, version=version, value=value, deleted=bool(deleted))

    def close(self) -> None:
        self.db.close()

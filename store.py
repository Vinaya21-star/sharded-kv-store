"""One node's data on disk, in SQLite."""

import sqlite3
from pathlib import Path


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
            "CREATE TABLE IF NOT EXISTS entries (key TEXT PRIMARY KEY, value TEXT NOT NULL)"
        )

    def get(self, key: str) -> str | None:
        row = self.db.execute("SELECT value FROM entries WHERE key = ?", (key,)).fetchone()
        return row[0] if row else None

    def put(self, key: str, value: str) -> None:
        self.db.execute(
            "INSERT INTO entries (key, value) VALUES (?, ?)"
            " ON CONFLICT (key) DO UPDATE SET value = excluded.value",
            (key, value),
        )

    def delete(self, key: str) -> bool:
        """Remove the key. Returns False if it wasn't there."""
        return self.db.execute("DELETE FROM entries WHERE key = ?", (key,)).rowcount > 0

    def close(self) -> None:
        self.db.close()

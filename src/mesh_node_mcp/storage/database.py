"""SQLite storage.

A single connection is shared and every access is serialised with a lock and
run in a worker thread, which keeps the event loop responsive without the
complexity of a connection pool. Schema changes are applied in order at
startup; a database written by a newer release is refused rather than
modified.
"""

from __future__ import annotations

import sqlite3
import threading
from collections.abc import Callable
from pathlib import Path

import anyio

from mesh_node_mcp.storage.migrations import MIGRATIONS

IN_MEMORY = ":memory:"


class DatabaseError(Exception):
    pass


class Database:
    def __init__(self, path: Path | str) -> None:
        self._path = str(path)
        self._lock = threading.Lock()
        self._conn: sqlite3.Connection | None = None

    def open(self) -> None:
        if self._conn is not None:
            return
        if self._path != IN_MEMORY:
            Path(self._path).parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(self._path, check_same_thread=False, isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys = ON")
        conn.execute("PRAGMA busy_timeout = 5000")
        if self._path != IN_MEMORY:
            conn.execute("PRAGMA journal_mode = WAL")
        try:
            apply_migrations(conn)
        except Exception:
            conn.close()
            raise
        self._conn = conn

    def close(self) -> None:
        with self._lock:
            if self._conn is not None:
                self._conn.close()
                self._conn = None

    async def run[T](self, fn: Callable[[sqlite3.Connection], T]) -> T:
        return await anyio.to_thread.run_sync(self.run_sync, fn)

    def run_sync[T](self, fn: Callable[[sqlite3.Connection], T]) -> T:
        with self._lock:
            if self._conn is None:
                raise DatabaseError("database is not open")
            return fn(self._conn)


def schema_version(conn: sqlite3.Connection) -> int:
    conn.execute("CREATE TABLE IF NOT EXISTS schema_version (version INTEGER NOT NULL)")
    row = conn.execute("SELECT MAX(version) FROM schema_version").fetchone()
    return int(row[0] or 0)


def apply_migrations(conn: sqlite3.Connection) -> None:
    current = schema_version(conn)
    if current > len(MIGRATIONS):
        raise DatabaseError(
            f"database schema version {current} is newer than this release supports "
            f"({len(MIGRATIONS)}); use a newer image or restore a backup"
        )
    for version, script in enumerate(MIGRATIONS[current:], start=current + 1):
        conn.executescript(
            f"BEGIN;\n{script}\nINSERT INTO schema_version (version) VALUES ({version});\nCOMMIT;"
        )

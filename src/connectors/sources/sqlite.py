from __future__ import annotations

import os
import sqlite3
import tempfile
from pathlib import Path
from typing import Any, Sequence

from .base import SourceConnector


SOURCE_STRATEGIES = ("live_snapshot", "snapshot_file")


class SQLiteReadSession:
    """Read-only SQLite query session backed by one consistent database file."""

    def __init__(self, connection: sqlite3.Connection, snapshot_path: str | None = None) -> None:
        self._connection = connection
        self._snapshot_path = snapshot_path

    def __enter__(self) -> "SQLiteReadSession":
        return self

    def __exit__(self, exc_type, exc_value, traceback) -> None:
        self.close()

    def close(self) -> None:
        if self._connection is None:
            return
        self._connection.close()
        self._connection = None  # type: ignore[assignment]
        if self._snapshot_path:
            try:
                os.remove(self._snapshot_path)
            except FileNotFoundError:
                pass

    def query(self, sql: str, params: Sequence[Any] = ()) -> list[dict[str, Any]]:
        cursor = self._connection.execute(sql, tuple(params))
        return [dict(row) for row in cursor.fetchall()]

    def scalar(self, sql: str, params: Sequence[Any] = ()) -> Any:
        row = self._connection.execute(sql, tuple(params)).fetchone()
        return row[0] if row is not None else None

    def table_names(self) -> set[str]:
        rows = self.query("SELECT name FROM sqlite_master WHERE type = 'table'")
        return {str(row["name"]) for row in rows}

    def columns(self, table: str) -> list[str]:
        if table not in self.table_names():
            return []
        escaped = table.replace('"', '""')
        return [str(row["name"]) for row in self.query(f'PRAGMA table_info("{escaped}")')]


class SQLiteConnector(SourceConnector):
    """Generic read-only connector for SQLite sources."""

    def run(self, source: str, **kwargs: Any) -> list[dict[str, Any]]:
        sql = kwargs.pop("sql")
        params = kwargs.pop("params", ())
        source_strategy = kwargs.pop("source_strategy", "snapshot_file")
        with self.open_session(source, source_strategy=source_strategy) as session:
            return session.query(sql, params)

    def open_session(
        self,
        source: str,
        *,
        source_strategy: str,
    ) -> SQLiteReadSession:
        if source_strategy not in SOURCE_STRATEGIES:
            raise ValueError(
                f"Unknown source_strategy '{source_strategy}'. Supported: {SOURCE_STRATEGIES}"
            )
        path = Path(source)
        if not path.is_file():
            raise FileNotFoundError(f"SQLite database not found: {source}")
        if source_strategy == "snapshot_file":
            return SQLiteReadSession(self._open_read_only(path))
        return self._snapshot_session(path)

    @staticmethod
    def _open_read_only(path: Path) -> sqlite3.Connection:
        connection = sqlite3.connect(f"{path.resolve().as_uri()}?mode=ro", uri=True)
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA query_only = ON")
        connection.execute("SELECT name FROM sqlite_master LIMIT 1").fetchone()
        return connection

    def _snapshot_session(self, path: Path) -> SQLiteReadSession:
        source = self._open_read_only(path)
        handle = tempfile.NamedTemporaryFile(suffix=".db", prefix="sqlite-snapshot-", delete=False)
        snapshot_path = handle.name
        handle.close()
        try:
            snapshot = sqlite3.connect(snapshot_path)
            source.backup(snapshot)
            snapshot.close()
        finally:
            source.close()
        return SQLiteReadSession(self._open_read_only(Path(snapshot_path)), snapshot_path)

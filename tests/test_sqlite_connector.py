import sqlite3

import pytest

from src.connectors.sources.sqlite import SQLiteConnector


def _build_db(path):
    with sqlite3.connect(path) as con:
        con.execute("CREATE TABLE measurements (uniqueID INTEGER PRIMARY KEY, value TEXT)")
        con.execute("INSERT INTO measurements VALUES (1, 'alpha')")
        con.commit()


def test_snapshot_file_session_executes_bound_queries_and_introspection(tmp_path):
    source = tmp_path / "source.db"
    _build_db(source)

    with SQLiteConnector().open_session(str(source), source_strategy="snapshot_file") as session:
        assert session.scalar("SELECT COUNT(*) FROM measurements") == 1
        assert session.query(
            "SELECT * FROM measurements WHERE uniqueID > ?", (0,)
        ) == [{"uniqueID": 1, "value": "alpha"}]
        assert session.table_names() == {"measurements"}
        assert session.columns("measurements") == ["uniqueID", "value"]


def test_live_snapshot_is_consistent_and_leaves_source_file_untouched(tmp_path):
    source = tmp_path / "source.db"
    _build_db(source)

    with SQLiteConnector().open_session(str(source), source_strategy="live_snapshot") as session:
        with sqlite3.connect(source) as con:
            con.execute("INSERT INTO measurements VALUES (2, 'beta')")
            con.commit()
        assert session.scalar("SELECT COUNT(*) FROM measurements") == 1

    with sqlite3.connect(source) as con:
        assert con.execute("SELECT COUNT(*) FROM measurements").fetchone()[0] == 2


def test_sqlite_connector_rejects_missing_file_and_unknown_strategy(tmp_path):
    connector = SQLiteConnector()

    with pytest.raises(FileNotFoundError):
        connector.open_session(str(tmp_path / "missing.db"), source_strategy="snapshot_file")

    source = tmp_path / "source.db"
    _build_db(source)
    with pytest.raises(ValueError, match="source_strategy"):
        connector.open_session(str(source), source_strategy="other")

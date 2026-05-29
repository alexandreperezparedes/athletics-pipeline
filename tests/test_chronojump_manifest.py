import sqlite3

import pytest

from src.orchestration.flows.chronojump.manifest import (
    CHRONOJUMP_ENTITIES,
    transient_table,
    validate_source,
)


def _chronojump_db(path, version="2.46", with_four_platforms=False):
    with sqlite3.connect(path) as con:
        con.execute("CREATE TABLE preferences (name TEXT, value TEXT)")
        con.execute("INSERT INTO preferences VALUES ('databaseVersion', ?)", (version,))
        con.execute("CREATE TABLE forceSensor (uniqueID INTEGER, personID INTEGER)")
        con.execute("CREATE TABLE tempJumpRj (uniqueID INTEGER)")
        if with_four_platforms:
            con.execute("CREATE TABLE fourPlatforms (uniqueID INTEGER)")
        con.commit()


def test_manifest_supports_v246_and_excludes_transient_tables(tmp_path):
    source = tmp_path / "chronojump.db"
    _chronojump_db(source)

    source_info = validate_source(str(source), source_strategy="snapshot_file")

    assert source_info.database_version == "2.46"
    assert "forceSensor" in source_info.available_tables
    assert "fourPlatforms" not in source_info.available_tables
    assert transient_table("tempJumpRj") is True
    assert CHRONOJUMP_ENTITIES["forceSensor"].key_column == "uniqueID"


def test_manifest_enables_later_optional_table_when_present(tmp_path):
    source = tmp_path / "chronojump.db"
    _chronojump_db(source, version="2.52", with_four_platforms=True)

    source_info = validate_source(str(source), source_strategy="snapshot_file")

    assert "fourPlatforms" in source_info.available_tables


def test_manifest_rejects_databases_older_than_baseline(tmp_path):
    source = tmp_path / "chronojump.db"
    _chronojump_db(source, version="2.45")

    with pytest.raises(ValueError, match="2.46"):
        validate_source(str(source), source_strategy="snapshot_file")


def test_manifest_ignores_sqlite_internal_tables(tmp_path):
    source = tmp_path / "chronojump.db"
    _chronojump_db(source)
    with sqlite3.connect(source) as con:
        con.execute("CREATE TABLE custom (id INTEGER PRIMARY KEY AUTOINCREMENT)")
        con.execute("INSERT INTO custom DEFAULT VALUES")
        con.commit()

    source_info = validate_source(str(source), source_strategy="snapshot_file")

    assert "custom" in source_info.unknown_tables
    assert "sqlite_sequence" not in source_info.unknown_tables

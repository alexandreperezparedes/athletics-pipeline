"""Tests for the tables.py DDL registry."""
from src.orchestration.ddl.tables import SILVER_TABLES, GOLD_TABLES, all_tables
from src.utils.config import config


def test_silver_tables_namespaced():
    assert all(name.startswith("silver.") for name in SILVER_TABLES)


def test_gold_tables_namespaced():
    assert all(name.startswith("gold.") for name in GOLD_TABLES)


def test_silver_tables_all_have_updated_at():
    for full_name, ddl in SILVER_TABLES.items():
        assert "_updated_at" in ddl, f"{full_name} missing _updated_at"


def test_silver_tables_no_ingest_timestamp():
    for full_name, ddl in SILVER_TABLES.items():
        assert "_ingest_timestamp" not in ddl, f"{full_name} still has _ingest_timestamp"


def test_gold_tables_no_pipeline_meta():
    for full_name, ddl in GOLD_TABLES.items():
        assert "_updated_at" not in ddl, f"{full_name} has stale _updated_at"
        assert "_ingest_timestamp" not in ddl, f"{full_name} has _ingest_timestamp"


def test_all_tables_bootstrap():
    """After running silver+gold init modules, every table in tables.py exists in the catalog."""
    spark = config.get_spark()
    for db in ("silver", "gold"):
        spark.sql(f"DROP DATABASE IF EXISTS {db} CASCADE")

    import runpy
    runpy.run_module("src.orchestration.ddl.silver", run_name="__main__")
    runpy.run_module("src.orchestration.ddl.gold", run_name="__main__")

    catalog_tables = set()
    for db in ("silver", "gold"):
        for table in spark.catalog.listTables(db):
            catalog_tables.add(f"{db}.{table.name}")

    declared = set(all_tables().keys())
    missing = declared - catalog_tables
    assert not missing, f"Tables declared in tables.py but missing in catalog: {missing}"


def test_rfea_tables_declared():
    assert "silver.rfea_ranking" in SILVER_TABLES
    assert "silver.rfea_ranking_state" in SILVER_TABLES
    assert "gold.rfea_ranking" in GOLD_TABLES

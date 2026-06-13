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


def test_silver_metadata_dates_are_timestamps():
    for full_name, ddl in SILVER_TABLES.items():
        assert "_updated_at" in ddl
        assert "_updated_at" in ddl and "TIMESTAMP" in next(
            line for line in ddl.splitlines() if "_updated_at" in line
        ), f"{full_name}._updated_at is not TIMESTAMP"

    assert "fetched_at        TIMESTAMP" in SILVER_TABLES["silver.rfea_ranking"]
    assert "last_crawled_at TIMESTAMP" in SILVER_TABLES["silver.rfea_ranking_state"]


def test_silver_tables_no_ingest_timestamp():
    for full_name, ddl in SILVER_TABLES.items():
        assert "_ingest_timestamp" not in ddl, f"{full_name} still has _ingest_timestamp"


def test_gold_tables_no_pipeline_meta():
    for full_name, ddl in GOLD_TABLES.items():
        assert "_updated_at" not in ddl, f"{full_name} has stale _updated_at"
        assert "_ingest_timestamp" not in ddl, f"{full_name} has _ingest_timestamp"


def test_all_tables_bootstrap(tmp_path):
    """After running silver+gold init modules, every table in tables.py exists in the catalog."""
    import runpy
    original_spark = config.get_spark()
    original_config = dict(config.SPARK_CONFIG)
    warehouse_dir = (tmp_path / "warehouse").as_posix()
    metastore_dir = (tmp_path / "metastore").as_posix()

    original_spark.stop()
    config.SPARK = None
    config.SPARK_CONFIG = {
        **original_config,
        "spark.sql.warehouse.dir": warehouse_dir,
        "spark.hadoop.javax.jdo.option.ConnectionURL": f"jdbc:derby:{metastore_dir};create=true",
    }

    try:
        spark = config.get_spark()
        runpy.run_module("src.orchestration.ddl.silver", run_name="__main__")
        runpy.run_module("src.orchestration.ddl.gold", run_name="__main__")

        catalog_tables = set()
        for db in ("silver", "gold"):
            for table in spark.catalog.listTables(db):
                catalog_tables.add(f"{db}.{table.name}")

        declared = set(all_tables().keys())
        missing = declared - catalog_tables
        assert not missing, f"Tables declared in tables.py but missing in catalog: {missing}"
    finally:
        if config.SPARK is not None:
            config.SPARK.stop()
        config.SPARK = None
        config.SPARK_CONFIG = original_config


def test_rfea_tables_declared():
    assert "silver.rfea_ranking" in SILVER_TABLES
    assert "silver.rfea_ranking_state" in SILVER_TABLES
    assert "gold.rfea_ranking" in GOLD_TABLES


def test_rfea_silver_schema_includes_source_backed_dimensions():
    ddl = SILVER_TABLES["silver.rfea_ranking"]
    declared_columns = {line.strip().split()[0] for line in ddl.splitlines() if line.strip()}

    assert "rfea_athlete_id" in declared_columns
    assert "athlete_id" not in declared_columns
    assert "event_key" in ddl
    assert "season" in ddl
    assert "style_code" in ddl
    assert "style_name" in ddl
    assert "main_category" in ddl
    assert "category_key" in ddl
    assert "category_name" in ddl
    assert "master_category" in ddl
    assert "gender_key" in ddl
    assert "gender_name" in ddl
    assert "sector_key" in ddl
    assert "sector_name" in ddl
    assert "event_variant" in ddl

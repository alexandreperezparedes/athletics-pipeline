"""Tests for the tables.py DDL registry."""
import re

from src.orchestration.ddl.tables import SILVER_TABLES, GOLD_TABLES, all_tables, table_schema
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


def test_sprint_trials_date_is_timestamp_in_silver_and_gold():
    assert "date           TIMESTAMP" in SILVER_TABLES["silver.sprint_trials"]
    assert ("date", "timestamp") in table_schema("gold.sprint_trials")


def test_sprint_trial_contracts():
    assert table_schema("silver.sprint_trials") == [
        ("date", "timestamp"),
        ("split_time", "double"),
        ("finish_time", "double"),
        ("athlete_name", "string"),
        ("test_name", "string"),
        ("start_distance", "double"),
        ("split_distance", "double"),
        ("end_distance", "double"),
        ("_updated_at", "timestamp"),
    ]
    assert table_schema("gold.sprint_trials") == [
        ("trial_id", "string"),
        ("athlete_id", "int"),
        ("date", "timestamp"),
        ("test_name", "string"),
        ("start_distance", "double"),
        ("end_distance", "double"),
        ("checkpoint_count", "int"),
    ]


def test_gold_sprint_segments_contract():
    assert table_schema("gold.sprint_segments") == [
        ("segment_id", "string"),
        ("trial_id", "string"),
        ("start_checkpoint_index", "int"),
        ("end_checkpoint_index", "int"),
        ("segment_index", "int"),
        ("start_distance", "double"),
        ("end_distance", "double"),
        ("segment_distance", "double"),
        ("segment_time", "double"),
        ("segment_type", "string"),
        ("average_velocity", "double"),
        ("acceleration_from_rest", "double"),
        ("velocity_gain_previous", "double"),
        ("velocity_gain_previous_pct", "double"),
        ("velocity_gain_prior_average", "double"),
        ("is_adjacent", "boolean"),
        ("is_full_trial", "boolean"),
    ]


def test_adr_progress_record_date_is_timestamp_in_silver_and_gold():
    assert "record_date     TIMESTAMP" in SILVER_TABLES["silver.adr_progress"]
    assert "record_date        TIMESTAMP" in GOLD_TABLES["gold.adr_progress"]


def test_gold_tables_no_pipeline_meta():
    for full_name, ddl in GOLD_TABLES.items():
        assert "_updated_at" not in ddl, f"{full_name} has stale _updated_at"
        assert "_ingest_timestamp" not in ddl, f"{full_name} has _ingest_timestamp"


def test_table_schema_returns_ordered_column_types_without_constraints():
    schema = table_schema("gold.jump_results")

    assert schema[:3] == [
        ("jump_id", "string"),
        ("athlete_id", "int"),
        ("source_system", "string"),
    ]
    assert schema[-1] == ("series_normalized_reactive_bosco_power_w_kg", "double")


def test_gold_exercises_uses_generic_numeric_identifier():
    ddl = GOLD_TABLES["gold.exercises"]

    assert "exercise_id  INT" in ddl
    assert "name         STRING" in ddl
    assert "device_type  STRING" in ddl
    assert "description  STRING" in ddl
    assert "source_exercise_id" not in ddl
    assert "_doc_id" not in ddl


def test_exercise_mapping_is_internal_silver_table():
    ddl = SILVER_TABLES["silver.exercise_mappings"]

    assert "accepted_value STRING" in ddl
    assert "is_default     BOOLEAN" in ddl
    assert "exercise_id    INT" in ddl
    assert "gold.exercise_mappings" not in GOLD_TABLES


def test_gold_adr_encoder_sessions_only_keeps_exercise_foreign_key():
    ddl = GOLD_TABLES["gold.adr_encoder_sessions"]

    assert "exercise_id    INT" in ddl
    assert not re.search(r"^\s*exercise\s+STRING", ddl, re.M)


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

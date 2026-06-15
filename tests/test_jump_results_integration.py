from pathlib import Path

from src.orchestration.core.base_flow import EXPORT_FILENAMES
from src.orchestration.ddl.tables import GOLD_TABLES, SILVER_TABLES


def test_unified_jump_results_contract_is_declared():
    assert EXPORT_FILENAMES["jump_results"] == "jump_results.json"
    assert EXPORT_FILENAMES["jump_types"] == "jump_types.json"
    ddl = GOLD_TABLES["gold.jump_results"]
    for column in (
        "jump_id",
        "athlete_id",
        "source_system",
        "source_record_id",
        "session_id",
        "date",
        "jump_type_id",
        "series_jump_number",
        "flight_time",
        "contact_time",
        "jump_height_cm",
        "rsi",
    ):
        assert column in ddl
    assert "datetime" not in ddl
    assert "jump_type             STRING" not in ddl
    assert "variant               STRING" not in ddl
    assert "date                  TIMESTAMP" in ddl


def test_jump_types_dimension_contract_is_declared():
    ddl = GOLD_TABLES["gold.jump_types"]
    for column in ("jump_type_id", "name", "variant", "description", "description_long"):
        assert column in ddl


def test_jump_type_mapping_contracts_are_declared_in_silver():
    ddl = SILVER_TABLES["silver.jump_type_mappings"]
    for column in ("accepted_value", "is_default", "jump_type_id", "_updated_at"):
        assert column in ddl


def test_legacy_source_specific_gold_jump_tables_are_retired():
    assert "gold.adr_jumping_sessions" not in GOLD_TABLES
    assert "gold.chronojump_jump_results" not in GOLD_TABLES


def test_unified_jump_results_does_not_read_legacy_gold_jump_tables():
    source = Path("src/orchestration/flows/jump_results/etl.py").read_text(encoding="utf-8")

    assert 'spark.table("gold.adr_jumping_sessions")' not in source
    assert 'spark.table("gold.chronojump_jump_results")' not in source
    assert 'spark.table("silver.adr_jumping_sessions")' in source

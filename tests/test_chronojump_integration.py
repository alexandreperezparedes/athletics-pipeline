from pathlib import Path

import yaml

from src.orchestration.core.base_flow import EXPORT_FILENAMES
from src.orchestration.ddl.tables import GOLD_TABLES, SILVER_TABLES


def test_chronojump_flow_registered_and_export_named():
    from src.orchestration.flows import _REGISTRY

    assert "chronojump" in [flow.name for flow in _REGISTRY]
    assert EXPORT_FILENAMES["chronojump_jump_results"] == "chronojump_jump_results.json"


def test_chronojump_curated_tables_declared():
    assert {
        "silver.chronojump_sessions",
        "silver.chronojump_persons",
        "silver.chronojump_person_sessions",
        "silver.chronojump_jump_types",
        "silver.chronojump_reactive_jump_types",
        "silver.chronojump_jumps",
        "silver.chronojump_reactive_jumps",
    }.issubset(SILVER_TABLES)
    assert "gold.chronojump_jump_results" in GOLD_TABLES
    assert "gold.chronojump_force_sensor_captures" not in GOLD_TABLES


def test_prefect_yaml_declares_full_and_incremental_chronojump_deployments():
    data = yaml.safe_load(Path("prefect.yaml").read_text(encoding="utf-8"))
    deployments = [
        deployment
        for deployment in data["deployments"]
        if deployment["entrypoint"].endswith(":chronojump")
    ]

    assert {deployment["parameters"]["mode"] for deployment in deployments} == {
        "full",
        "incremental",
    }
    assert all(deployment["schedules"][0]["active"] is False for deployment in deployments)

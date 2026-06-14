"""Tests for ADR_STEPS structure invariants."""
import re

import pytest

from src.orchestration.ddl.tables import GOLD_TABLES, SILVER_TABLES
from src.orchestration.flows.adr.queries import (
    ADR_JUMP_TYPE_BY_SESSION_NAME_TOKEN,
    ADR_STEPS,
)
from src.etl.steps import (
    CastStep,
    ExplodeStep,
    MapDimensionStep,
    MapTokenStep,
    RenameStep,
    SelectStep,
)
from src.utils.config import config


@pytest.fixture(scope="module")
def spark():
    return config.get_spark()


def test_encoder_sessions_silver_select_columns_match_explode():
    """SelectStep must reference columns produced upstream — no phantoms."""
    silver_steps = ADR_STEPS["encoder_sessions"]["silver"]

    explode_step = next(s for s in silver_steps if isinstance(s, ExplodeStep))
    explode_outputs = {col.name for col in explode_step._columns}
    explode_outputs |= {"session_id", "session_name", "test_date", "_athlete_name"}

    select_step = next(s for s in silver_steps if isinstance(s, SelectStep))
    select_inputs = set(select_step._columns)

    missing = select_inputs - explode_outputs
    assert not missing, f"SelectStep references columns not produced upstream: {missing}"


def test_encoder_sessions_gold_only_keeps_canonical_exercise_id(spark):
    gold_steps = ADR_STEPS["encoder_sessions"]["gold"]
    exercise_step = next(step for step in gold_steps if isinstance(step, MapDimensionStep))
    select_step = gold_steps[-1]
    assert exercise_step._target == "silver.exercise_mappings"
    assert isinstance(select_step, SelectStep)
    assert "exercise" not in select_step._columns
    assert "exercise_id" in select_step._columns
    assert "exercise_id    INT" in GOLD_TABLES["gold.adr_encoder_sessions"]


def test_velocity_profiles_silver_selects_ddl_columns_before_updated_at():
    """Velocity profiles silver must not leak raw Bronze columns into Delta writes."""
    silver_steps = ADR_STEPS["velocity_profiles"]["silver"]

    select_step = silver_steps[-1]

    assert isinstance(select_step, SelectStep)
    ddl_columns = re.findall(
        r"^\s*([A-Za-z_][A-Za-z0-9_]*)\s+", SILVER_TABLES["silver.adr_velocity_profiles"], re.M
    )
    expected_columns = [column for column in ddl_columns if column != "_updated_at"]
    assert select_step._columns == expected_columns


def test_progress_record_date_is_cast_to_timestamp_in_silver_after_rename():
    silver_steps = ADR_STEPS["progress"]["silver"]
    rename_index = next(
        index for index, step in enumerate(silver_steps) if isinstance(step, RenameStep)
    )
    timestamp_cast_index = next(
        index
        for index, step in enumerate(silver_steps)
        if isinstance(step, CastStep)
        and any(
            spec.source == "record_date" and spec.dtype == "timestamp"
            for spec in step._specs
        )
    )

    assert timestamp_cast_index > rename_index


def test_jumping_sessions_classification_is_gold_only():
    silver_steps = ADR_STEPS["jumping_sessions"]["silver"]
    gold_steps = ADR_STEPS["jumping_sessions"]["gold"]

    assert not any(isinstance(step, MapTokenStep) for step in silver_steps)
    assert sum(isinstance(step, MapTokenStep) for step in gold_steps) == 1


def test_jumping_sessions_declares_session_name_token_mapping():
    assert ADR_JUMP_TYPE_BY_SESSION_NAME_TOKEN == {
        "cmj": "CMJ(t)",
        "rj": "RJ(t)",
        "ej": "RJ(t)",
    }


def test_jumping_sessions_classifies_default_exercise_from_session_name(spark):
    gold_steps = ADR_STEPS["jumping_sessions"]["gold"]
    map_token_step = next(step for step in gold_steps if isinstance(step, MapTokenStep))
    rows = [
        ("cmj 12s", "Salto Libre", "SaltoLibre"),
        ("CMJ 30Z", "Salto Libre", "SaltoLibre"),
        ("rj 6s", "Salto Libre", "SaltoLibre"),
        ("ej 6s c brazo", "Salto Libre", "SaltoLibre"),
        ("project session", "Salto Libre", "SaltoLibre"),
        ("free session", "Salto Libre", "SaltoLibre"),
        ("cmj 15s", "Abalakov", "Abalakov"),
        (None, "Salto Libre", "SaltoLibre"),
    ]
    df = spark.createDataFrame(rows, ["session_name", "exercise", "exercise_id"])

    result = {
        row["session_name"]: (row["exercise"], row["exercise_id"])
        for row in map_token_step.run(df, "jumping_sessions").collect()
    }

    assert result["cmj 12s"] == ("CMJ(t)", "CMJ(t)")
    assert result["CMJ 30Z"] == ("CMJ(t)", "CMJ(t)")
    assert result["rj 6s"] == ("RJ(t)", "RJ(t)")
    assert result["ej 6s c brazo"] == ("RJ(t)", "RJ(t)")
    assert result["project session"] == ("Salto Libre", "SaltoLibre")
    assert result["free session"] == ("Salto Libre", "SaltoLibre")
    assert result["cmj 15s"] == ("Abalakov", "Abalakov")
    assert result[None] == ("Salto Libre", "SaltoLibre")

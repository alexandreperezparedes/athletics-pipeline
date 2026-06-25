from datetime import datetime

import pytest

from src.orchestration.flows.jump_results.etl import (
    CANONICAL_COLUMNS,
    JumpResultsFlow,
    _canonicalize_adr as _canonicalize_adr_impl,
    _canonicalize_chronojump as _canonicalize_chronojump_impl,
    _validate_jump_results,
)
from src.orchestration.flows.jump_results.jump_types import (
    JUMP_TYPE_ROWS,
    jump_type_mapping_dataframe,
)
from src.utils.config import config


@pytest.fixture(scope="module")
def spark():
    return config.get_spark()


@pytest.fixture(scope="module", autouse=True)
def jump_type_mappings(spark):
    jump_type_mapping_dataframe(spark).createOrReplaceTempView("jump_type_mappings")


def _canonicalize_adr(df):
    return _canonicalize_adr_impl(df, mapping_target="jump_type_mappings")


def _canonicalize_chronojump(df):
    return _canonicalize_chronojump_impl(
        df,
        mapping_target="jump_type_mappings",
    )


def test_jump_type_catalog_has_stable_unique_identifiers_and_readable_variants():
    assert [row.jump_type_id for row in JUMP_TYPE_ROWS] == list(range(23))
    assert len({row.jump_type_id for row in JUMP_TYPE_ROWS}) == len(JUMP_TYPE_ROWS)
    assert len({(row.name, row.variant) for row in JUMP_TYPE_ROWS}) == len(JUMP_TYPE_ROWS)
    assert all(row.variant and row.variant[0].isupper() for row in JUMP_TYPE_ROWS)
    assert JUMP_TYPE_ROWS[0].jump_type_id == 0


def test_jump_type_catalog_defines_shared_mapping_values():
    assert all(
        accepted_value == accepted_value.lower()
        for row in JUMP_TYPE_ROWS
        for accepted_value in row.accepted_values
    )
    assert {
        (accepted_value, row.jump_type_id)
        for row in JUMP_TYPE_ROWS
        for accepted_value in row.accepted_values
    } >= {("cmj(t)", 8), ("rj(j)", 15)}


def test_adr_adapter_converts_units_classification_and_stable_id(spark):
    source = spark.createDataFrame(
        [
            {
                "session_id": "abc",
                "session_name": "cmj 12s",
                "test_date": datetime(2026, 1, 2, 10, 30),
                "index": 4,
                "jump_type": "jump",
                "flight_time_ms": 500.0,
                "height_cm": 30.0,
                "contact_time_ms": 200.0,
                "rsi": 1.5,
                "box_height_cm": 20.0,
                "load": 12.5,
                "exercise": "CMJ(t)",
                "exercise_id": "CMJ(t)",
                "athlete_id": 7,
            }
        ]
    )

    first = _canonicalize_adr(source).collect()[0].asDict()
    second = _canonicalize_adr(source).collect()[0].asDict()

    assert list(_canonicalize_adr(source).columns) == CANONICAL_COLUMNS
    assert first["jump_id"] == second["jump_id"]
    assert first["source_system"] == "ADR"
    assert first["source_record_id"] == "jump:abc:4"
    assert len(first["session_id"]) == 32
    assert first["series_jump_number"] == 4
    assert first["jump_type_id"] == 8
    assert "jump_type" not in first
    assert "variant" not in first
    assert first["flight_time"] == pytest.approx(0.5)
    assert first["contact_time"] == pytest.approx(0.2)
    assert first["extra_weight_kg"] == pytest.approx(12.5)
    assert first["initial_speed_ms"] == pytest.approx((2 * 9.81 * 0.3) ** 0.5)
    assert first["q_index"] == pytest.approx(2.5)
    assert first["dj_index"] == pytest.approx(150.0)
    assert str(first["date"]) == "2026-01-02 10:30:00"


@pytest.mark.parametrize(
    ("session_name", "expected_jump_type_id"),
    [
        ("cmj 15a", 8),
        ("rj 6s", 16),
        ("ej 6s c brazo", 16),
    ],
)
def test_adr_adapter_classifies_salto_libre_from_session_name(
    spark,
    session_name,
    expected_jump_type_id,
):
    source = spark.createDataFrame(
        [
            {
                "session_id": "abc",
                "session_name": session_name,
                "test_date": datetime(2026, 1, 2, 10, 30),
                "index": 4,
                "jump_type": "jump",
                "flight_time_ms": 500.0,
                "height_cm": 30.0,
                "contact_time_ms": 200.0,
                "rsi": 1.5,
                "box_height_cm": 20.0,
                "exercise": "Salto Libre",
                "exercise_id": "SaltoLibre",
                "athlete_id": 7,
            }
        ]
    )

    result = _canonicalize_adr(source).collect()[0].asDict()

    assert result["jump_type_id"] == expected_jump_type_id
    assert "jump_type" not in result
    assert "variant" not in result


def test_chronojump_adapter_uses_series_jump_number_in_stable_id(spark):
    source = spark.createDataFrame(
        [
            {
                "source_event_id": 9,
                "event_kind": "reactive_jump",
                "series_jump_number": 1,
                "source_session_id": 3,
                "session_name": "Reactive",
                "test_datetime": datetime(2026, 1, 2, 10, 30),
                "jump_type": "RJ",
                "flight_time": 0.5,
                "contact_time": 0.2,
                "jump_height_cm": 30.0,
                "reactive_strength_index": 1.5,
                "body_weight_kg": 70.0,
                "extra_weight_kg": 0.0,
                "weight": 0.0,
                "initial_speed_ms": 2.5,
                "q_index": 2.5,
                "dj_index": 150.0,
                "dynamic_rebound_index": 0.8,
                "stiffness": 12000.0,
                "jump_power_w": 1000.0,
                "jump_power_formula": "Chronojump DJ",
                "normalized_power_w_kg": 14.2,
                "series_id": 9,
                "jumps": 2,
                "total_time": 1.6,
                "avg_flight_time": 0.55,
                "max_flight_time": 0.6,
                "avg_contact_time": 0.25,
                "max_contact_time": 0.3,
                "reactive_bosco_power_w": 900.0,
                "normalized_reactive_bosco_power_w_kg": 12.8,
                "fall": 10.0,
                "athlete_id": 7,
            },
            {
                "source_event_id": 9,
                "event_kind": "reactive_jump",
                "series_jump_number": 2,
                "source_session_id": 3,
                "session_name": "Reactive",
                "test_datetime": datetime(2026, 1, 2, 10, 30),
                "jump_type": "RJ",
                "flight_time": 0.6,
                "contact_time": 0.3,
                "jump_height_cm": 40.0,
                "reactive_strength_index": 1.4,
                "body_weight_kg": 70.0,
                "extra_weight_kg": 0.0,
                "weight": 0.0,
                "initial_speed_ms": 2.8,
                "q_index": 2.0,
                "dj_index": 100.0,
                "dynamic_rebound_index": 0.7,
                "stiffness": 11000.0,
                "jump_power_w": 1100.0,
                "jump_power_formula": "Chronojump DJ",
                "normalized_power_w_kg": 15.7,
                "series_id": 9,
                "jumps": 2,
                "total_time": 1.6,
                "avg_flight_time": 0.55,
                "max_flight_time": 0.6,
                "avg_contact_time": 0.25,
                "max_contact_time": 0.3,
                "reactive_bosco_power_w": 900.0,
                "normalized_reactive_bosco_power_w_kg": 12.8,
                "fall": 10.0,
                "athlete_id": 7,
            },
        ]
    )

    rows = _canonicalize_chronojump(source).collect()

    assert list(_canonicalize_chronojump(source).columns) == CANONICAL_COLUMNS
    assert rows[0]["source_system"] == "Chronojump"
    assert rows[0]["source_record_id"] == "reactive_jump:9"
    assert rows[0]["jump_type_id"] == 14
    assert "jump_type" not in rows[0].asDict()
    assert "variant" not in rows[0].asDict()
    assert rows[0]["jump_id"] != rows[1]["jump_id"]
    assert rows[0]["extra_weight_percent"] == pytest.approx(0.0)
    assert rows[0]["initial_speed_ms"] == pytest.approx(2.5)
    assert rows[0]["q_index"] == pytest.approx(2.5)
    assert rows[0]["jump_power_formula"] == "Chronojump DJ"
    assert rows[0]["series_id"] == 9
    assert rows[0]["series_jump_count"] == 2
    assert rows[0]["series_reactive_bosco_power_w"] == pytest.approx(900.0)


def test_chronojump_adapter_replaces_reused_source_session_with_analytical_session_id(spark):
    base = {
        "event_kind": "jump",
        "series_jump_number": 0,
        "source_session_id": 3,
        "session_name": "Shared source session",
        "jump_type": "CMJ",
        "flight_time": 0.5,
        "contact_time": 0.2,
        "jump_height_cm": 30.0,
        "reactive_strength_index": 1.5,
        "body_weight_kg": 70.0,
        "extra_weight_kg": 0.0,
        "jump_power_w": 1000.0,
        "normalized_power_w_kg": 14.2,
        "fall": 10.0,
        "athlete_id": 7,
    }
    source = spark.createDataFrame(
        [
            {**base, "source_event_id": 1, "test_datetime": datetime(2026, 1, 2, 10, 30)},
            {**base, "source_event_id": 2, "test_datetime": datetime(2026, 1, 2, 11, 30)},
            {**base, "source_event_id": 3, "test_datetime": datetime(2026, 1, 3, 10, 30)},
        ]
    )

    rows = _canonicalize_chronojump(source).orderBy("source_record_id").collect()

    assert rows[0]["session_id"] == rows[1]["session_id"]
    assert rows[0]["session_id"] != rows[2]["session_id"]
    assert len(rows[0]["session_id"]) == 32


def test_chronojump_adapter_maps_full_known_type_catalog(spark):
    expected = {
        "ABK": (1, "ABK", "Standard"),
        "ABKl": (2, "ABK", "Loaded"),
        "CMJ": (3, "CMJ", "Standard"),
        "CMJ Continuo 15-30-1M": (4, "CMJ", "Continuous 15-30-1M"),
        "CMJl": (5, "CMJ", "Loaded"),
        "DJa": (11, "DJ", "Arms"),
        "DJna": (12, "DJ", "No arms"),
        "Free": (13, "Free", "Standard"),
        "RJ(j)": (15, "RJ", "Jumps"),
        "Rocket": (17, "Rocket", "Standard"),
        "SJ": (18, "SJ", "Standard"),
        "SJl": (19, "SJ", "Loaded"),
        "slCMJleft": (6, "CMJ", "Left"),
        "slCMJright": (7, "CMJ", "Right"),
        "TakeOff": (20, "TakeOff", "Standard"),
        "TakeOffWeight": (21, "TakeOff", "Loaded"),
        "triple jump": (22, "Triple jump", "Standard"),
    }
    source = spark.createDataFrame(
        [
            {
                "source_event_id": index,
                "event_kind": "jump",
                "series_jump_number": index,
                "source_session_id": 3,
                "session_name": "Catalog",
                "test_datetime": datetime(2026, 1, 2, 10, 30),
                "jump_type": source_type,
                "flight_time": 0.5,
                "contact_time": 0.2,
                "jump_height_cm": 30.0,
                "reactive_strength_index": 1.5,
                "body_weight_kg": 70.0,
                "extra_weight_kg": 20.0 if source_type.endswith("l") else 0.0,
                "jump_power_w": 1000.0,
                "normalized_power_w_kg": 14.2,
                "fall": 10.0,
                "athlete_id": 7,
            }
            for index, source_type in enumerate(expected, start=1)
        ]
    )

    result = {
        row["source_record_id"].split(":")[-1]: row["jump_type_id"]
        for row in _canonicalize_chronojump(source).collect()
    }

    assert {
        source_type: result[str(index)]
        for index, source_type in enumerate(expected, start=1)
    } == {source_type: fields[0] for source_type, fields in expected.items()}


def test_chronojump_adapter_maps_unrecognized_source_type_to_unknown(spark):
    source = spark.createDataFrame(
        [
            {
                "source_event_id": 1,
                "event_kind": "jump",
                "series_jump_number": 1,
                "source_session_id": 3,
                "session_name": "Catalog",
                "test_datetime": datetime(2026, 1, 2, 10, 30),
                "jump_type": "Future Chronojump Type",
                "flight_time": 0.5,
                "contact_time": 0.2,
                "jump_height_cm": 30.0,
                "reactive_strength_index": 1.5,
                "body_weight_kg": 70.0,
                "extra_weight_kg": 0.0,
                "jump_power_w": 1000.0,
                "normalized_power_w_kg": 14.2,
                "fall": 10.0,
                "athlete_id": 7,
            }
        ]
    )

    result = _canonicalize_chronojump(source).collect()[0].asDict()

    assert result["jump_type_id"] == 0
    assert "jump_type" not in result
    assert "variant" not in result


def test_validation_rejects_duplicate_physical_jump_ids(spark):
    source = spark.createDataFrame(
        [
            ("same", "ADR", "jump:a:1", 3),
            ("same", "ADR", "jump:a:1", 3),
        ],
        ["jump_id", "source_system", "source_record_id", "jump_type_id"],
    )

    with pytest.raises(ValueError, match="duplicate jump_id"):
        _validate_jump_results(source)


def test_jump_results_accepts_cascade_arguments(monkeypatch):
    class FakeDataFrame:
        def isEmpty(self):
            return False

    flow = JumpResultsFlow()
    monkeypatch.setattr(flow, "task_gold", lambda: FakeDataFrame())
    monkeypatch.setattr(
        flow,
        "publish_run_summary",
        lambda **kwargs: None,
    )

    result = flow.run(layers=["gold"], dependencies=False, emit_metrics=False)

    assert isinstance(result["gold"], FakeDataFrame)

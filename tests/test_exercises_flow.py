import pytest

from src.etl.dimensions import write_mapping_dimension
from src.etl.steps import MapDimensionStep
from src.orchestration.flows.exercises import etl as exercises_etl
from src.orchestration.flows.exercises.etl import (
    EXERCISE_CATALOG,
    exercise_mapping_dataframe,
    exercises_dataframe,
)
from src.utils.config import config


def test_exercise_dimension_uses_explicit_catalog_ids():
    spark = config.get_spark()
    rows = [row.asDict() for row in exercises_dataframe(spark).orderBy("exercise_id").collect()]

    assert rows == [
        {
            "exercise_id": exercise["exercise_id"],
            "name": exercise["name"],
            "device_type": exercise["device_type"],
            "description": exercise["description"],
        }
        for exercise in EXERCISE_CATALOG
    ]
    assert [row["exercise_id"] for row in rows] == list(range(len(rows)))
    assert rows[0] == {
        "exercise_id": 0,
        "name": "Unknown",
        "device_type": "Encoder",
        "description": "Exercise not yet identified",
    }


def test_map_dimension_accepts_canonical_names_and_lowercase_aliases():
    spark = config.get_spark()
    exercise_mapping_dataframe(spark).createOrReplaceTempView("exercise_mappings")
    source = spark.createDataFrame(
        [
            (1, "Bench press"),
            (2, " PRESS   DE BANCA "),
            (3, "sentadilla profunda"),
            (4, "not configured"),
            (5, None),
        ],
        ["row_id", "exercise"],
    )

    step = MapDimensionStep(
        target="exercise_mappings",
        source_column="exercise",
        attach=["exercise_id"],
    )
    result = {
        row["row_id"]: row["exercise_id"]
        for row in step.run(source, "exercise_test").collect()
    }

    assert result == {1: 1, 2: 1, 3: 2, 4: 0, 5: 0}


def test_map_dimension_can_filter_unmatched_rows():
    spark = config.get_spark()
    exercise_mapping_dataframe(spark).createOrReplaceTempView("exercise_mappings")
    source = spark.createDataFrame(
        [(1, "Bench press"), (2, "not configured")],
        ["row_id", "exercise"],
    )

    result = MapDimensionStep(
        target="exercise_mappings",
        source_column="exercise",
        attach=["exercise_id"],
        filter=True,
    ).run(source, "exercise_test")

    assert [row["row_id"] for row in result.collect()] == [1]


def test_mapping_dimension_rejects_invalid_contract_before_write(monkeypatch):
    spark = config.get_spark()
    invalid_mapping = spark.createDataFrame(
        [("bench press", False, 1), ("bench press", False, 2)],
        "accepted_value STRING, is_default BOOLEAN, exercise_id INT",
    )
    monkeypatch.setattr(
        "src.etl.dimensions.DeltaSink",
        lambda: pytest.fail("DeltaSink must not run for an invalid mapping"),
    )

    with pytest.raises(ValueError, match="exactly one default"):
        write_mapping_dimension(invalid_mapping, table="silver.invalid_mapping")


def test_exercise_aliases_are_lowercase():
    assert all(
        alias == alias.lower()
        for exercise in EXERCISE_CATALOG
        for alias in exercise["accepted_values"]
    )


def test_exercise_catalog_covers_dashboard_encoder_values():
    accepted_values = {
        value
        for exercise in EXERCISE_CATALOG
        for value in [exercise["name"].lower(), *exercise["accepted_values"]]
    }

    assert {
        "media sentadilla",
        "sentadilla profunda",
        "ejercicio libre",
        "peso muerto",
        "hip thrust",
        "press de banca",
        "sentadilla búlgara",
    } <= accepted_values


def test_exercise_mapping_rejects_invalid_catalog_when_created(monkeypatch):
    invalid_catalog = [dict(exercise, is_default=True) for exercise in EXERCISE_CATALOG]
    monkeypatch.setattr(exercises_etl, "EXERCISE_CATALOG", invalid_catalog)

    with pytest.raises(ValueError, match="exactly one default"):
        exercise_mapping_dataframe(config.get_spark())

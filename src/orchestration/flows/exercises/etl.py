from __future__ import annotations

import argparse
from typing import Any

import pyspark.sql.functions as sf
from pyspark.sql import DataFrame, SparkSession

from ....connectors.sinks.delta import DeltaSink
from ....etl.dimensions import write_mapping_dimension
from ....utils.config import config
from ...core.base_flow import BaseFlow


EXERCISE_COLUMNS = ["exercise_id", "name", "device_type", "description"]
EXERCISE_CATALOG = [
    {
        "exercise_id": 0,
        "name": "Unknown",
        "accepted_values": [],
        "is_default": True,
        "device_type": "Encoder",
        "description": "Exercise not yet identified",
    },
    {
        "exercise_id": 1,
        "name": "Bench press",
        "accepted_values": ["press de banca"],
        "is_default": False,
        "device_type": "Encoder",
        "description": "Encoder bench press",
    },
    {
        "exercise_id": 2,
        "name": "Deep squat",
        "accepted_values": ["sentadilla profunda"],
        "is_default": False,
        "device_type": "Encoder",
        "description": "Encoder deep squat",
    },
]


def _exercise_mapping_rows() -> list[tuple[str | None, bool, int]]:
    rows = []
    for exercise in EXERCISE_CATALOG:
        if exercise["is_default"]:
            rows.append((None, True, exercise["exercise_id"]))
            continue
        accepted_values = [exercise["name"].lower(), *exercise["accepted_values"]]
        rows.extend(
            (" ".join(value.split()), False, exercise["exercise_id"])
            for value in accepted_values
        )
    return rows


def _validate_exercise_catalog() -> None:
    defaults = [exercise for exercise in EXERCISE_CATALOG if exercise["is_default"]]
    if len(defaults) != 1:
        raise ValueError("Exercise mapping must have exactly one default exercise")
    if defaults[0]["accepted_values"]:
        raise ValueError("Default exercise must not define accepted_values")

    accepted_values = [
        value
        for exercise in EXERCISE_CATALOG
        if not exercise["is_default"]
        for value in [exercise["name"].lower(), *exercise["accepted_values"]]
    ]
    normalized = [" ".join(value.split()) for value in accepted_values]
    if any(value != value.lower() for value in accepted_values):
        raise ValueError("Exercise accepted_values must be lowercase")
    if len(normalized) != len(set(normalized)):
        raise ValueError("Exercise accepted_values must be unique")


def exercise_mapping_dataframe(spark: SparkSession) -> DataFrame:
    _validate_exercise_catalog()
    return spark.createDataFrame(
        _exercise_mapping_rows(),
        "accepted_value STRING, is_default BOOLEAN, exercise_id INT",
    ).withColumn("_updated_at", sf.current_timestamp())


def canonical_exercise_id_sql(column_name: str) -> str:
    _validate_exercise_catalog()
    normalized = f"lower(regexp_replace(trim(coalesce({column_name}, '')), '\\\\s+', ' '))"
    clauses = " ".join(
        f"WHEN {normalized} = '{accepted_value}' THEN {exercise_id}"
        for accepted_value, is_default, exercise_id in _exercise_mapping_rows()
        if not is_default
    )
    default_id = next(
        exercise_id
        for _accepted_value, is_default, exercise_id in _exercise_mapping_rows()
        if is_default
    )
    return f"CASE {clauses} ELSE {default_id} END"


def exercises_dataframe(spark: SparkSession) -> DataFrame:
    rows = [
        {column: exercise[column] for column in EXERCISE_COLUMNS}
        for exercise in EXERCISE_CATALOG
    ]
    return spark.createDataFrame(
        rows,
        "exercise_id INT, name STRING, device_type STRING, description STRING",
    ).select(*EXERCISE_COLUMNS)


class ExercisesFlow(BaseFlow):
    name = "exercises"
    help = "Regenerate the canonical exercise dimension"

    def run(
        self,
        emit_metrics: bool = True,
        dependencies: bool = False,
    ) -> dict[str, Any]:
        spark = config.get_spark()
        exercises = exercises_dataframe(spark)
        mappings = exercise_mapping_dataframe(spark)
        write_mapping_dimension(mappings, table="silver.exercise_mappings")
        DeltaSink().run(exercises, table="gold.exercises", mode="overwrite")
        self.publish_run_summary(
            title="exercises run summary",
            details={"source": "canonical catalog"},
            emit_metrics=emit_metrics,
        )
        return {"silver": mappings, "gold": exercises}

    def add_subparser(self, sub: Any) -> None:
        parser = sub.add_parser(self.name, help=self.help)
        parser.set_defaults(func=self._run_from_args)

    def _run_from_args(self, args: argparse.Namespace) -> int:
        self.run()
        return 0

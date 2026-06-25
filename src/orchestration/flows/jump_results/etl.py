from __future__ import annotations

import argparse
from functools import reduce
from typing import Any, Optional

import pyspark.sql.functions as sf
from pyspark.sql import DataFrame

from ....connectors.sinks.delta import DeltaSink
from ....connectors.sinks.json import JSONSink
from ....etl.steps import AlignSchemaStep, EnsureColumnsStep, GenerateIdStep, MapDimensionStep
from ....utils.config import config
from ...core.base_flow import BaseFlow, EXPORT_FILENAMES
from ...ddl.tables import table_schema
from ..adr.queries import ADR_STEPS
from ..chronojump.etl import ChronojumpFlow


CANONICAL_SCHEMA = table_schema("gold.jump_results")
CANONICAL_COLUMNS = [column for column, _value_type in CANONICAL_SCHEMA]


def _adr_source_type() -> sf.Column:
    return sf.coalesce("exercise_id", "exercise", "jump_type")


def _finish_canonical(
    df: DataFrame,
    mapping_target: str,
    session_id_sources: list[str],
) -> DataFrame:
    df = MapDimensionStep(
        target=mapping_target,
        source_column="__source_jump_type",
        attach=["jump_type_id"],
    ).run(df, "jump_results")
    df = GenerateIdStep(session_id_sources, "session_id").run(df, "jump_results")
    df = GenerateIdStep(
        ["source_system", "source_record_id", "series_jump_number"],
        "jump_id",
    ).run(df, "jump_results")
    return AlignSchemaStep(CANONICAL_SCHEMA).run(df, "jump_results")


def _canonicalize_adr(
    df: DataFrame,
    mapping_target: str = "silver.jump_type_mappings",
) -> DataFrame:
    df = EnsureColumnsStep([("load", "double")]).run(df, "jump_results")
    height_m = sf.col("height_cm").cast("double") / sf.lit(100.0)
    flight_time = sf.col("flight_time_ms").cast("double") / sf.lit(1000.0)
    contact_time = sf.col("contact_time_ms").cast("double") / sf.lit(1000.0)
    source_record_id = sf.concat_ws(":", sf.lit("jump"), "session_id", sf.col("index").cast("string"))
    return _finish_canonical(
        df.withColumn("__source_jump_type", _adr_source_type())
        .withColumn("__source_session_id", sf.col("session_id"))
        .withColumn("source_system", sf.lit("ADR"))
        .withColumn("source_record_id", source_record_id)
        .withColumn("date", sf.col("test_date"))
        .withColumn("series_jump_number", sf.col("index").cast("int"))
        .withColumn("flight_time", flight_time)
        .withColumn("contact_time", contact_time)
        .withColumn("jump_height_cm", sf.col("height_cm"))
        .withColumn("extra_weight_kg", sf.col("load"))
        .withColumn("initial_speed_ms", sf.sqrt(sf.lit(2.0) * sf.lit(9.81) * height_m))
        .withColumn("q_index", flight_time / contact_time)
        .withColumn("dj_index", sf.lit(100.0) * (flight_time - contact_time) / contact_time),
        mapping_target,
        ["source_system", "__source_session_id"],
    )


def _adr_jump_results_from_silver(df: DataFrame) -> DataFrame:
    for step in ADR_STEPS["jumping_sessions"]["gold"]:
        df = step.run(df, "jumping_sessions")
    return df


def _canonicalize_chronojump(
    df: DataFrame,
    mapping_target: str = "silver.jump_type_mappings",
) -> DataFrame:
    df = EnsureColumnsStep(
        [
            ("series_jump_number", "int"), ("weight", "double"),
            ("jumps", "int"), ("total_time", "double"),
            ("avg_flight_time", "double"),
            ("max_flight_time", "double"), ("avg_contact_time", "double"),
            ("max_contact_time", "double"), ("reactive_bosco_power_w", "double"),
            ("normalized_reactive_bosco_power_w_kg", "double"),
        ]
    ).run(df, "jump_results")
    source_record_id = sf.concat_ws(":", sf.coalesce("event_kind", sf.lit("jump")), sf.col("source_event_id").cast("string"))
    return _finish_canonical(
        df.withColumn("__source_jump_type", sf.col("jump_type"))
        .withColumn("__event_kind", sf.coalesce("event_kind", sf.lit("jump")))
        .withColumn("__session_date", sf.to_date("test_datetime"))
        .withColumn("source_system", sf.lit("Chronojump"))
        .withColumn("source_record_id", source_record_id)
        .withColumn("date", sf.col("test_datetime"))
        .withColumn("rsi", sf.col("reactive_strength_index"))
        .withColumn("extra_weight_percent", sf.col("weight"))
        .withColumn("fall_height_cm", sf.col("fall"))
        .withColumn("series_jump_count", sf.col("jumps"))
        .withColumn("series_total_time", sf.col("total_time"))
        .withColumn("series_avg_flight_time", sf.col("avg_flight_time"))
        .withColumn("series_max_flight_time", sf.col("max_flight_time"))
        .withColumn("series_avg_contact_time", sf.col("avg_contact_time"))
        .withColumn("series_max_contact_time", sf.col("max_contact_time"))
        .withColumn("series_reactive_bosco_power_w", sf.col("reactive_bosco_power_w"))
        .withColumn(
            "series_normalized_reactive_bosco_power_w_kg",
            sf.col("normalized_reactive_bosco_power_w_kg"),
        ),
        mapping_target,
        ["source_system", "athlete_id", "__session_date", "__event_kind", "jump_type_id"],
    )


def _validate_jump_results(df: DataFrame) -> None:
    required = ["jump_id", "source_system", "source_record_id", "jump_type_id"]
    null_identifier = reduce(lambda left, right: left | right, (sf.col(column).isNull() for column in required))
    if df.filter(null_identifier).limit(1).count():
        raise ValueError("jump results contain null required identifiers")
    if df.groupBy("jump_id").count().filter(sf.col("count") > 1).limit(1).count():
        raise ValueError("jump results contain duplicate jump_id values")


class JumpResultsFlow(BaseFlow):
    name = "jump-results"
    help = "Build the unified canonical Gold jump table"

    def __init__(self) -> None:
        super().__init__()
        self.task_gold = self.make_task(self._gold, task_name="jump_results_gold")
        self.task_export = self.make_task(self._export_gold, task_name="jump_results_export")

    def _gold(self) -> DataFrame:
        spark = config.get_spark()
        gold = _canonicalize_adr(
            _adr_jump_results_from_silver(spark.table("silver.adr_jumping_sessions"))
        ).unionByName(
            _canonicalize_chronojump(ChronojumpFlow().build_jump_metrics_from_silver())
        )
        _validate_jump_results(gold)
        DeltaSink().run(gold, table="gold.jump_results", mode="overwrite")
        return gold

    def _export_gold(self, df: DataFrame, export_profile: Optional[str]) -> str:
        destination = self.resolve_export_destination(EXPORT_FILENAMES["jump_results"], profile=export_profile)
        JSONSink().run(df, destination, partitions=None, format="json")
        return destination

    def run(
        self,
        export: bool = False,
        export_profile: Optional[str] = None,
        emit_metrics: bool = True,
        layers: Optional[list[str]] = None,
        dependencies: bool = False,
    ) -> dict[str, Any]:
        if layers is not None and set(layers) != {"gold"}:
            raise ValueError("Jump results only supports the Gold layer")
        gold = self.task_gold()
        if export and not gold.isEmpty():
            self.task_export(gold, export_profile)
        self.publish_run_summary(title="jump results run summary", details={"layers": ["gold"]}, emit_metrics=emit_metrics)
        return {"gold": gold}

    def add_subparser(self, sub: Any) -> None:
        parser = sub.add_parser(self.name, help=self.help)
        parser.add_argument("--export", action="store_true", default=False)
        parser.set_defaults(func=self._run_from_args)

    def _run_from_args(self, args: argparse.Namespace) -> int:
        self.run(export=args.export)
        return 0

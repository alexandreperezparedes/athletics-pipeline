from __future__ import annotations

import argparse
import json
from datetime import datetime
from pathlib import Path
from typing import Any, Optional
from uuid import uuid4

import pyspark.sql.functions as sf
from loguru import logger
from pyspark.errors import AnalysisException
from pyspark.sql import DataFrame, Window

from ....connectors.sinks.delta import DeltaSink
from ....connectors.sinks.json import JSONSink
from ....connectors.sources.sqlite import SQLiteConnector
from ....etl.steps import LookupStep
from ....utils.config import config
from ...core.base_flow import ALL_LAYERS, BaseFlow, EXPORT_FILENAMES
from .manifest import CHRONOJUMP_ENTITIES, EntitySpec, inspect_session


CURATED_ENTITIES = {
    "session": "silver.chronojump_sessions",
    "person77": "silver.chronojump_persons",
    "personSession77": "silver.chronojump_person_sessions",
    "jumpType": "silver.chronojump_jump_types",
    "jumpRjType": "silver.chronojump_reactive_jump_types",
    "jump": "silver.chronojump_jumps",
    "jumpRj": "silver.chronojump_reactive_jumps",
}


def _state_path() -> Path:
    return Path(config.path("bronze")) / "chronojump_state" / "latest.json"


def _quoted(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _source_path(value: str) -> str:
    return str(config.resolve_path(value)) if value else ""


def _safe_date(column: str) -> sf.Column:
    parsed = sf.to_date(column)
    return sf.when(parsed >= sf.lit("1900-01-01").cast("date"), parsed)


def _safe_timestamp(column: str) -> sf.Column:
    parsed = sf.coalesce(
        sf.to_timestamp(column, "yyyy-MM-dd_HH-mm-ss"),
        sf.to_timestamp(sf.regexp_replace(column, "_", " ")),
    )
    return sf.when(parsed >= sf.lit("1900-01-01 00:00:00").cast("timestamp"), parsed)


def _positive(column: sf.Column) -> sf.Column:
    return column.isNotNull() & (column > 0)


def _safe_divide(numerator: sf.Column, denominator: sf.Column) -> sf.Column:
    return sf.when(_positive(denominator), numerator / denominator)


def _jump_height_m(flight_time: sf.Column) -> sf.Column:
    return sf.when(_positive(flight_time), sf.lit(4.905) * (flight_time / sf.lit(2.0)) ** 2)


def _add_chronojump_measures(df: DataFrame) -> DataFrame:
    flight = sf.coalesce(sf.col("flight_time"), sf.col("avg_flight_time"))
    contact = sf.coalesce(sf.col("contact_time"), sf.col("avg_contact_time"))
    fall_m = sf.coalesce(sf.col("fall"), sf.lit(0.0)) / sf.lit(100.0)
    height_m = _jump_height_m(flight)
    height_cm = height_m * sf.lit(100.0)
    extra_weight = sf.when(
        sf.col("body_weight_kg").isNotNull() & sf.col("weight").isNotNull(),
        sf.col("body_weight_kg") * sf.col("weight") / sf.lit(100.0),
    )
    total_mass = sf.col("body_weight_kg") + sf.coalesce(extra_weight, sf.lit(0.0))
    dj_power = _safe_divide(
        total_mass * sf.lit(9.81) * (fall_m + sf.lit(1.22625) * sf.col("flight_time") ** 2),
        sf.col("contact_time"),
    )
    lewis_power = (
        sf.sqrt(sf.lit(4.9))
        * sf.lit(9.8)
        * total_mass
        * sf.sqrt(_jump_height_m(sf.col("flight_time")))
    )
    stiffness_denominator = (
        contact**2
        * (((flight + contact) / sf.lit(3.141592653589793)) - (contact / sf.lit(4.0)))
    )
    reactive_bosco_denominator = (
        sf.lit(4.0) * sf.col("jumps") * (sf.col("total_time") - sf.col("avg_flight_time") * sf.col("jumps"))
    )

    return (
        df.withColumn("body_weight_kg", sf.col("body_weight_kg").cast("double"))
        .withColumn("extra_weight_kg", extra_weight.cast("double"))
        .withColumn("jump_height_m", height_m)
        .withColumn("jump_height_cm", height_cm)
        .withColumn("initial_speed_ms", sf.sqrt(sf.lit(2.0) * sf.lit(9.81) * height_m))
        .withColumn("q_index", _safe_divide(flight, contact))
        .withColumn("dj_index", _safe_divide(sf.lit(100.0) * (flight - contact), contact))
        .withColumn("reactive_strength_index", _safe_divide(height_m, contact))
        .withColumn(
            "dynamic_rebound_index",
            _safe_divide(fall_m + height_m, sf.lit(9.81) * contact**2),
        )
        .withColumn(
            "stiffness",
            sf.when(
                _positive(total_mass) & _positive(flight) & _positive(contact) & _positive(stiffness_denominator),
                total_mass * sf.lit(3.141592653589793) * (flight + contact) / stiffness_denominator,
            ),
        )
        .withColumn(
            "jump_power_w",
            sf.when(
                (sf.col("event_kind") == "jump")
                & _positive(sf.col("flight_time"))
                & _positive(total_mass)
                & _positive(sf.col("contact_time")),
                dj_power,
            ).when(
                (sf.col("event_kind") == "jump")
                & _positive(sf.col("flight_time"))
                & _positive(total_mass),
                lewis_power,
            ),
        )
        .withColumn(
            "jump_power_formula",
            sf.when(
                (sf.col("event_kind") == "jump")
                & _positive(sf.col("flight_time"))
                & _positive(total_mass)
                & _positive(sf.col("contact_time")),
                sf.lit("Chronojump DJ"),
            ).when(
                (sf.col("event_kind") == "jump")
                & _positive(sf.col("flight_time"))
                & _positive(total_mass),
                sf.lit("Lewis 1974"),
            ),
        )
        .withColumn(
            "reactive_bosco_power_w",
            sf.when(
                (sf.col("event_kind") == "reactive_jump")
                & _positive(sf.col("avg_flight_time"))
                & _positive(sf.col("jumps"))
                & _positive(sf.col("total_time"))
                & _positive(reactive_bosco_denominator),
                sf.lit(9.81)
                * sf.lit(9.81)
                * sf.col("avg_flight_time")
                * sf.col("jumps")
                * sf.col("total_time")
                / reactive_bosco_denominator,
            ),
        )
    )


def _add_chronojump_session_metrics(df: DataFrame) -> DataFrame:
    test_date = sf.to_date("test_datetime")
    test_year = sf.year(test_date)
    season_start_year = sf.when(sf.month(test_date) >= 9, test_year).otherwise(test_year - 1)
    session_window = Window.partitionBy("athlete_id", test_date, "event_kind", "jump_type")
    attempt_window = session_window.orderBy(
        sf.col("test_datetime").asc_nulls_last(), sf.col("source_event_id")
    )
    season_window = (
        Window.partitionBy("athlete_id", "season", "event_kind", "jump_type")
        .orderBy(sf.col("test_date").asc_nulls_last(), sf.col("test_datetime").asc_nulls_last(), sf.col("source_event_id"))
        .rowsBetween(Window.unboundedPreceding, Window.currentRow)
    )

    enriched = (
        df.withColumn("test_date", test_date)
        .withColumn("test_year", test_year.cast("int"))
        .withColumn(
            "season",
            sf.concat_ws("-", season_start_year.cast("string"), (season_start_year + 1).cast("string")),
        )
        .withColumn("normalized_power_w_kg", _safe_divide(sf.col("jump_power_w"), sf.col("body_weight_kg")))
        .withColumn(
            "normalized_reactive_bosco_power_w_kg",
            _safe_divide(sf.col("reactive_bosco_power_w"), sf.col("body_weight_kg")),
        )
    )

    return (
        enriched.withColumn("session_attempt_number", sf.row_number().over(attempt_window))
        .withColumn("session_attempt_count", sf.count(sf.lit(1)).over(session_window).cast("int"))
        .withColumn("session_max_jump_height_cm", sf.max("jump_height_cm").over(session_window))
        .withColumn("session_min_jump_height_cm", sf.min("jump_height_cm").over(session_window))
        .withColumn("session_avg_jump_height_cm", sf.avg("jump_height_cm").over(session_window))
        .withColumn(
            "session_max_normalized_power_w_kg",
            sf.max("normalized_power_w_kg").over(session_window),
        )
        .withColumn(
            "session_min_normalized_power_w_kg",
            sf.min("normalized_power_w_kg").over(session_window),
        )
        .withColumn(
            "session_avg_normalized_power_w_kg",
            sf.avg("normalized_power_w_kg").over(session_window),
        )
        .withColumn(
            "session_max_reactive_strength_index",
            sf.max("reactive_strength_index").over(session_window),
        )
        .withColumn(
            "session_min_reactive_strength_index",
            sf.min("reactive_strength_index").over(session_window),
        )
        .withColumn(
            "session_avg_reactive_strength_index",
            sf.avg("reactive_strength_index").over(session_window),
        )
        .withColumn(
            "season_to_date_max_jump_height_cm",
            sf.max("jump_height_cm").over(season_window),
        )
        .withColumn(
            "season_to_date_min_jump_height_cm",
            sf.min("jump_height_cm").over(season_window),
        )
        .withColumn(
            "season_to_date_max_normalized_power_w_kg",
            sf.max("normalized_power_w_kg").over(season_window),
        )
        .withColumn(
            "season_to_date_min_normalized_power_w_kg",
            sf.min("normalized_power_w_kg").over(season_window),
        )
        .withColumn(
            "season_to_date_max_reactive_strength_index",
            sf.max("reactive_strength_index").over(season_window),
        )
        .withColumn(
            "season_to_date_min_reactive_strength_index",
            sf.min("reactive_strength_index").over(season_window),
        )
    )


class ChronojumpFlow(BaseFlow):
    name = "chronojump"
    help = "Chronojump SQLite medallion pipeline (Bronze -> Silver -> Gold)"

    def __init__(self) -> None:
        super().__init__()
        self.task_bronze = self.make_task(self._ingest, task_name="chronojump_bronze")
        self.task_silver = self.make_task(self._silver, task_name="chronojump_silver")
        self.task_gold = self.make_task(self._gold, task_name="chronojump_gold")
        self.task_export = self.make_task(self._export_gold, task_name="chronojump_export")

    @staticmethod
    def _load_state() -> dict[str, Any]:
        path = _state_path()
        if not path.exists():
            return {"watermarks": {}}
        with path.open("r", encoding="utf-8") as handle:
            value = json.load(handle)
        return value if isinstance(value, dict) else {"watermarks": {}}

    @staticmethod
    def _save_state(state: dict[str, Any]) -> None:
        path = _state_path()
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("w", encoding="utf-8") as handle:
            json.dump(state, handle, ensure_ascii=False, indent=2)

    def _ingest(self, source_path: str, source_strategy: str, mode: str) -> dict[str, Any]:
        if mode not in {"full", "incremental"}:
            raise ValueError("Chronojump mode must be 'full' or 'incremental'")
        state = self._load_state()
        if mode == "incremental" and not state.get("last_full_batch_id"):
            raise ValueError("Chronojump incremental mode requires a successful full load first")
        batch_id = str(uuid4())
        ingested_at = datetime.now().isoformat()
        next_watermarks = dict(state.get("watermarks", {}))
        writes: dict[str, int] = {}
        skipped: list[str] = []

        with SQLiteConnector().open_session(source_path, source_strategy=source_strategy) as session:
            source = inspect_session(session)
            if source.unknown_tables:
                logger.warning(
                    "[chronojump] unsupported persisted tables detected: {}",
                    sorted(source.unknown_tables),
                )
            spark = config.get_spark()
            sink = DeltaSink()
            for table in sorted(source.available_tables):
                spec = CHRONOJUMP_ENTITIES[table]
                source_columns = set(source.columns_by_table.get(table, ()))
                key_column = spec.key_column if spec.key_column in source_columns else None
                rows = self._query_rows(session, spec, mode, next_watermarks, key_column)
                if not rows:
                    writes[table] = 0
                    continue
                enriched = [
                    {
                        **row,
                        "_ingest_batch_id": batch_id,
                        "_ingest_mode": mode,
                        "_ingested_at": ingested_at,
                        "_database_version": source.database_version,
                        "_source_strategy": source_strategy,
                    }
                    for row in rows
                ]
                sink.run(
                    spark.createDataFrame(enriched),
                    table=f"bronze.{spec.bronze_table}",
                    mode="append",
                )
                writes[table] = len(enriched)
                if key_column:
                    next_watermarks[table] = max(int(row[key_column]) for row in rows)

        new_state = {
            **state,
            "database_version": source.database_version,
            "last_successful_batch_id": batch_id,
            "last_mode": mode,
            "last_ingested_at": ingested_at,
            "watermarks": next_watermarks,
        }
        if mode == "full":
            new_state["last_full_batch_id"] = batch_id
            new_state["last_full_ingested_at"] = ingested_at
        self._save_state(new_state)
        return {"batch_id": batch_id, "tables": writes, "skipped": skipped}

    @staticmethod
    def _query_rows(
        session: Any,
        spec: EntitySpec,
        mode: str,
        watermarks: dict[str, int],
        key_column: Optional[str] = None,
    ):
        sql = f"SELECT * FROM {_quoted(spec.source_table)}"
        params: tuple[Any, ...] = ()
        if mode == "incremental" and key_column:
            sql += f" WHERE {_quoted(key_column)} > ?"
            params = (int(watermarks.get(spec.source_table, -1)),)
        return session.query(sql, params)

    def inspect_metadata(
        self,
        source_path: Optional[str] = None,
        source_strategy: Optional[str] = None,
    ) -> dict[str, Any]:
        settings = config.pipeline_config.get("chronojump", {})
        configured_path = source_path or settings.get("source_path", "")
        path = _source_path(configured_path)
        strategy = source_strategy or settings.get("source_strategy", "snapshot_file")
        if not path:
            raise ValueError("Chronojump source_path is required")

        try:
            session_context = SQLiteConnector().open_session(path, source_strategy=strategy)
        except FileNotFoundError as exc:
            raise FileNotFoundError(
                "SQLite database not found for chronojump.source_path. "
                f"Configured value: {configured_path!r}. Resolved path: {path!r}."
            ) from exc

        with session_context as session:
            source = inspect_session(session)
            report: dict[str, Any] = {
                "database_version": source.database_version,
                "source_strategy": strategy,
                "supported_tables_present": sorted(source.available_tables),
                "supported_tables_absent": sorted(
                    set(CHRONOJUMP_ENTITIES) - set(source.available_tables)
                ),
                "unknown_persisted_tables": sorted(source.unknown_tables),
                "tables": {},
                "force_sensor_summary": None,
            }
            for table in sorted(source.available_tables):
                columns = list(source.columns_by_table[table])
                table_report: dict[str, Any] = {
                    "columns": columns,
                    "row_count": session.scalar(f"SELECT COUNT(*) FROM {_quoted(table)}"),
                }
                spec = CHRONOJUMP_ENTITIES[table]
                if spec.key_column and spec.key_column in columns:
                    table_report["incremental_key"] = spec.key_column
                    table_report["max_unique_id"] = session.scalar(
                        f"SELECT MAX(CAST({_quoted(spec.key_column)} AS INTEGER)) "
                        f"FROM {_quoted(table)}"
                    )
                report["tables"][table] = table_report

            if "forceSensor" in source.available_tables:
                columns = set(source.columns_by_table["forceSensor"])
                summary = {
                    "capture_count": report["tables"]["forceSensor"]["row_count"],
                }
                for column in ("personID", "sessionID", "exerciseID"):
                    if column in columns:
                        summary[f"distinct_{column}"] = session.scalar(
                            f"SELECT COUNT(DISTINCT {_quoted(column)}) FROM forceSensor "
                            f"WHERE {_quoted(column)} IS NOT NULL"
                        )
                for column in ("filename", "url"):
                    if column in columns:
                        summary[f"non_empty_{column}_count"] = session.scalar(
                            f"SELECT COUNT(*) FROM forceSensor "
                            f"WHERE {_quoted(column)} IS NOT NULL "
                            f"AND TRIM(CAST({_quoted(column)} AS TEXT)) <> ''"
                        )
                report["force_sensor_summary"] = summary
            return report

    @staticmethod
    def _ensure_columns(df: DataFrame, columns: list[str]) -> DataFrame:
        for column in columns:
            if column not in df.columns:
                df = df.withColumn(column, sf.lit(None))
        return df

    def _current_rows(self, source_table: str) -> DataFrame:
        state = self._load_state()
        full_batch = state.get("last_full_batch_id")
        if not full_batch:
            raise ValueError("Chronojump Silver requires a successful full load first")
        spec = CHRONOJUMP_ENTITIES[source_table]
        df = config.get_spark().table(f"bronze.{spec.bronze_table}")
        baseline = df.filter(sf.col("_ingest_batch_id") == sf.lit(full_batch))
        incremental = df.filter(
            (sf.col("_ingest_mode") == sf.lit("incremental"))
            & (sf.col("_ingested_at") > sf.lit(state["last_full_ingested_at"]))
        )
        current = baseline.unionByName(incremental, allowMissingColumns=True)
        if spec.key_column:
            ordering = Window.partitionBy(spec.key_column).orderBy(sf.col("_ingested_at").desc())
            current = (
                current.withColumn("_chronojump_latest", sf.row_number().over(ordering))
                .filter(sf.col("_chronojump_latest") == 1)
                .drop("_chronojump_latest")
            )
        else:
            latest_batch = current.agg(sf.max("_ingested_at").alias("_latest")).collect()[0]["_latest"]
            current = current.filter(sf.col("_ingested_at") == sf.lit(latest_batch))
        return current

    def _silver(self) -> dict[str, DataFrame]:
        updated_at = datetime.now().isoformat()
        outputs = {
            "session": self._silver_sessions(updated_at),
            "person77": self._silver_persons(updated_at),
            "personSession77": self._silver_person_sessions(updated_at),
            "jumpType": self._silver_jump_types(updated_at),
            "jumpRjType": self._silver_reactive_jump_types(updated_at),
            "jump": self._silver_jumps(updated_at),
            "jumpRj": self._silver_reactive_jumps(updated_at),
        }
        for source_table, df in outputs.items():
            DeltaSink().run(df, table=CURATED_ENTITIES[source_table], mode="overwrite")
        return outputs

    def _silver_sessions(self, updated_at: str) -> DataFrame:
        df = self._ensure_columns(
            self._current_rows("session"), ["uniqueID", "name", "place", "date", "comments"]
        )
        return df.select(
            sf.col("uniqueID").cast("int").alias("source_session_id"),
            sf.col("name").alias("session_name"),
            "place",
            _safe_date("date").alias("session_date"),
            "comments",
        ).withColumn("_updated_at", sf.lit(updated_at))

    def _silver_persons(self, updated_at: str) -> DataFrame:
        df = self._ensure_columns(
            self._current_rows("person77"), ["uniqueID", "name", "sex", "dateborn", "description"]
        )
        return df.select(
            sf.col("uniqueID").cast("int").alias("source_person_id"),
            sf.col("name").alias("_athlete_name"),
            "sex",
            _safe_date("dateborn").alias("birth_date"),
            "description",
        ).withColumn("_updated_at", sf.lit(updated_at))

    def _silver_person_sessions(self, updated_at: str) -> DataFrame:
        df = self._ensure_columns(
            self._current_rows("personSession77"),
            ["uniqueID", "personID", "sessionID", "height", "weight", "comments"],
        )
        return df.select(
            sf.col("uniqueID").cast("int").alias("source_person_session_id"),
            sf.col("personID").cast("int").alias("source_person_id"),
            sf.col("sessionID").cast("int").alias("source_session_id"),
            sf.col("height").cast("double").alias("height_cm"),
            sf.col("weight").cast("double").alias("weight_kg"),
            "comments",
        ).withColumn("_updated_at", sf.lit(updated_at))

    def _silver_jump_types(self, updated_at: str) -> DataFrame:
        df = self._ensure_columns(
            self._current_rows("jumpType"), ["name", "startIn", "weight", "description"]
        )
        return df.select(
            sf.col("name").alias("jump_type"),
            sf.col("startIn").cast("int").alias("start_in"),
            sf.col("weight").cast("int").alias("weight"),
            "description",
        ).withColumn("_updated_at", sf.lit(updated_at))

    def _silver_reactive_jump_types(self, updated_at: str) -> DataFrame:
        df = self._ensure_columns(
            self._current_rows("jumpRjType"),
            ["name", "startIn", "weight", "jumpsLimited", "fixedValue", "description"],
        )
        return df.select(
            sf.col("name").alias("jump_type"),
            sf.col("startIn").cast("int").alias("start_in"),
            sf.col("weight").cast("int").alias("weight"),
            sf.col("jumpsLimited").cast("int").alias("jumps_limited"),
            sf.col("fixedValue").cast("double").alias("fixed_value"),
            "description",
        ).withColumn("_updated_at", sf.lit(updated_at))

    def _silver_jumps(self, updated_at: str) -> DataFrame:
        fields = [
            "uniqueID",
            "personID",
            "sessionID",
            "type",
            "tv",
            "tc",
            "fall",
            "weight",
            "description",
            "angle",
            "simulated",
            "datetime",
        ]
        df = self._ensure_columns(self._current_rows("jump"), fields)
        return df.select(
            sf.col("uniqueID").cast("int").alias("source_jump_id"),
            sf.col("personID").cast("int").alias("source_person_id"),
            sf.col("sessionID").cast("int").alias("source_session_id"),
            sf.col("type").alias("jump_type"),
            sf.col("tv").cast("double").alias("flight_time"),
            sf.col("tc").cast("double").alias("contact_time"),
            sf.col("fall").cast("double").alias("fall"),
            sf.col("weight").cast("double").alias("weight"),
            "description",
            sf.col("angle").cast("double").alias("angle"),
            sf.col("simulated").cast("int").alias("simulated"),
            _safe_timestamp("datetime").alias("test_datetime"),
        ).withColumn("_updated_at", sf.lit(updated_at))

    def _silver_reactive_jumps(self, updated_at: str) -> DataFrame:
        fields = [
            "uniqueID",
            "personID",
            "sessionID",
            "type",
            "tvMax",
            "tcMax",
            "fall",
            "weight",
            "description",
            "tvAvg",
            "tcAvg",
            "tvString",
            "tcString",
            "jumps",
            "time",
            "limited",
            "angleString",
            "simulated",
            "datetime",
        ]
        df = self._ensure_columns(self._current_rows("jumpRj"), fields)
        return df.select(
            sf.col("uniqueID").cast("int").alias("source_jump_id"),
            sf.col("personID").cast("int").alias("source_person_id"),
            sf.col("sessionID").cast("int").alias("source_session_id"),
            sf.col("type").alias("jump_type"),
            sf.col("tvMax").cast("double").alias("max_flight_time"),
            sf.col("tcMax").cast("double").alias("max_contact_time"),
            sf.col("fall").cast("double").alias("fall"),
            sf.col("weight").cast("double").alias("weight"),
            "description",
            sf.col("tvAvg").cast("double").alias("avg_flight_time"),
            sf.col("tcAvg").cast("double").alias("avg_contact_time"),
            sf.col("tvString").alias("flight_times"),
            sf.col("tcString").alias("contact_times"),
            sf.col("jumps").cast("int").alias("jumps"),
            sf.col("time").cast("double").alias("total_time"),
            "limited",
            sf.col("angleString").alias("angle_string"),
            sf.col("simulated").cast("int").alias("simulated"),
            _safe_timestamp("datetime").alias("test_datetime"),
        ).withColumn("_updated_at", sf.lit(updated_at))

    def _gold(self) -> DataFrame:
        spark = config.get_spark()
        jumps = spark.table("silver.chronojump_jumps").alias("j")
        reactive = spark.table("silver.chronojump_reactive_jumps").alias("r")
        persons = spark.table("silver.chronojump_persons").alias("p")
        person_sessions = spark.table("silver.chronojump_person_sessions").alias("ps")
        sessions = spark.table("silver.chronojump_sessions").alias("s")
        jump_types = spark.table("silver.chronojump_jump_types").alias("jt")
        reactive_types = spark.table("silver.chronojump_reactive_jump_types").alias("rt")
        simple = (
            jumps.join(persons, sf.col("j.source_person_id") == sf.col("p.source_person_id"), "left")
            .join(
                person_sessions,
                (sf.col("j.source_person_id") == sf.col("ps.source_person_id"))
                & (sf.col("j.source_session_id") == sf.col("ps.source_session_id")),
                "left",
            )
            .join(sessions, sf.col("j.source_session_id") == sf.col("s.source_session_id"), "left")
            .join(jump_types, sf.col("j.jump_type") == sf.col("jt.jump_type"), "left")
            .select(
                sf.col("j.source_jump_id").alias("source_event_id"),
                sf.lit("jump").alias("event_kind"),
                "j.source_person_id",
                "p._athlete_name",
                "j.source_session_id",
                "s.session_name",
                "s.session_date",
                "j.jump_type",
                sf.col("jt.description").alias("type_description"),
                "j.flight_time",
                "j.contact_time",
                sf.lit(None).cast("double").alias("max_flight_time"),
                sf.lit(None).cast("double").alias("max_contact_time"),
                sf.lit(None).cast("double").alias("avg_flight_time"),
                sf.lit(None).cast("double").alias("avg_contact_time"),
                "j.fall",
                "j.weight",
                sf.col("ps.weight_kg").alias("body_weight_kg"),
                sf.lit(None).cast("int").alias("jumps"),
                sf.lit(None).cast("double").alias("total_time"),
                "j.angle",
                sf.lit(None).cast("string").alias("angle_string"),
                "j.simulated",
                "j.test_datetime",
                sf.col("j.description").alias("source_description"),
            )
        )
        reactive_joined = (
            reactive.join(persons, sf.col("r.source_person_id") == sf.col("p.source_person_id"), "left")
            .join(
                person_sessions,
                (sf.col("r.source_person_id") == sf.col("ps.source_person_id"))
                & (sf.col("r.source_session_id") == sf.col("ps.source_session_id")),
                "left",
            )
            .join(sessions, sf.col("r.source_session_id") == sf.col("s.source_session_id"), "left")
            .join(reactive_types, sf.col("r.jump_type") == sf.col("rt.jump_type"), "left")
            .select(
                sf.col("r.source_jump_id").alias("source_event_id"),
                sf.lit("reactive_jump").alias("event_kind"),
                "r.source_person_id",
                "p._athlete_name",
                "r.source_session_id",
                "s.session_name",
                "s.session_date",
                "r.jump_type",
                sf.col("rt.description").alias("type_description"),
                sf.lit(None).cast("double").alias("flight_time"),
                sf.lit(None).cast("double").alias("contact_time"),
                "r.max_flight_time",
                "r.max_contact_time",
                "r.avg_flight_time",
                "r.avg_contact_time",
                "r.fall",
                "r.weight",
                sf.col("ps.weight_kg").alias("body_weight_kg"),
                "r.jumps",
                "r.total_time",
                sf.lit(None).cast("double").alias("angle"),
                "r.angle_string",
                "r.simulated",
                "r.test_datetime",
                sf.col("r.description").alias("source_description"),
            )
        )
        joined = simple.unionByName(reactive_joined)
        gold = _add_chronojump_session_metrics(
            self._attach_athletes(_add_chronojump_measures(joined))
        )
        DeltaSink().run(gold, table="gold.chronojump_jump_results", mode="overwrite")
        return gold

    @staticmethod
    def _attach_athletes(df: DataFrame) -> DataFrame:
        try:
            return LookupStep(
                target="silver.athletes",
                left_on="_athlete_name",
                right_on="alias_normalized",
                attach=["athlete_id"],
                on_miss="null",
                drop_left=False,
            ).run(df, "chronojump_jump_results")
        except AnalysisException as exc:
            if "TABLE_OR_VIEW_NOT_FOUND" not in str(exc):
                raise
            logger.warning(
                "[chronojump] silver.athletes is unavailable; preserving rows with null athlete_id"
            )
            return df.withColumn("athlete_id", sf.lit(None).cast("int"))

    def _export_gold(self, df: DataFrame, export_profile: Optional[str]) -> str:
        destination = self.resolve_export_destination(
            EXPORT_FILENAMES["chronojump_jump_results"], profile=export_profile
        )
        JSONSink().run(df, destination, partitions=None, format="json")
        return destination

    def run(
        self,
        layers: Optional[list[str]] = None,
        mode: str = "full",
        source_path: Optional[str] = None,
        source_strategy: Optional[str] = None,
        date: Optional[str] = None,
        export: bool = False,
        export_profile: Optional[str] = None,
        emit_metrics: bool = True,
        dependencies: bool = True,
    ) -> dict[str, Any]:
        settings = config.pipeline_config.get("chronojump", {})
        path = _source_path(source_path or settings.get("source_path", ""))
        strategy = source_strategy or settings.get("source_strategy", "snapshot_file")
        selected_mode = mode or settings.get("default_mode", "full")
        selected_layers = set(layers or ALL_LAYERS)
        bronze = silver = gold = None
        if "bronze" in selected_layers:
            if not path:
                raise ValueError("Chronojump source_path is required")
            bronze = self.task_bronze(path, strategy, selected_mode)
        if "silver" in selected_layers:
            silver = self.task_silver()
        if "gold" in selected_layers:
            gold = self.task_gold()
        if export and gold is not None and not gold.isEmpty():
            self.task_export(gold, export_profile)
        self.publish_run_summary(
            title="chronojump run summary",
            details={"layers": sorted(selected_layers), "mode": selected_mode, "source_strategy": strategy},
            emit_metrics=emit_metrics,
        )
        if dependencies:
            self._cascade(layers)
        return {"bronze": bronze, "silver": silver, "gold": gold}

    def add_subparser(self, sub: Any) -> None:
        parser = sub.add_parser(self.name, help=self.help)
        parser.add_argument("--layer", dest="layers", nargs="+", choices=list(ALL_LAYERS), default=None)
        parser.add_argument("--mode", choices=["full", "incremental"], default="full")
        parser.add_argument("--source-path", default=None)
        parser.add_argument(
            "--source-strategy", choices=["live_snapshot", "snapshot_file"], default=None
        )
        parser.add_argument(
            "--inspect-metadata",
            action="store_true",
            default=False,
            help="Print privacy-preserving source schema/count metadata without running ETL",
        )
        parser.add_argument("--date", default=None)
        parser.add_argument("--export", action="store_true", default=False)
        parser.add_argument("--no-dependencies", dest="dependencies", action="store_false", default=True)
        parser.set_defaults(func=self._run_from_args)

    def _run_from_args(self, args: argparse.Namespace) -> int:
        if getattr(args, "inspect_metadata", False):
            report = self.inspect_metadata(
                source_path=args.source_path,
                source_strategy=args.source_strategy,
            )
            print(json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True))
            return 0
        self.run(
            layers=args.layers,
            mode=args.mode,
            source_path=args.source_path,
            source_strategy=args.source_strategy,
            date=args.date,
            export=args.export,
            dependencies=args.dependencies,
        )
        return 0

"""Sprint Trials full ETL pipeline: Bronze → Silver → Gold.

This module provides a BaseFlow-backed SprintTrialsFlow and normalization
helpers for both V1 (Comment-based) and V2 (Athlete/Test columns) input
formats. It includes extraction of embedded distances from the `Test`
column using a robust regex that accepts two- or three-number expressions.
"""
from __future__ import annotations

import argparse
import os
from typing import Any, Dict, List, Optional

import pyspark.sql.functions as sf
from pyspark.sql.window import Window
from loguru import logger

from ...core.base_flow import BaseFlow, ALL_LAYERS, EXPORT_FILENAMES
from .queries import SPRINT_TRIALS_STEPS, DISTANCE_MAP
from ....connectors.sources.csv import CSVConnector
from ....connectors.sinks.delta import DeltaSink
from ....connectors.sinks.json import JSONSink
from ....etl.raw_ingestor import RawFileIngestor
from ....utils.config import config
from .gold import build_sprint_gold

# V1 comment pattern: "Name 70-71-150"
_V1_COMMENT_PATTERN = r"^(.+?)[ \t]+([0-9]+)-([0-9]+)-([0-9]+)$"
# Embedded distance pattern in Test name. Accepts two or three numbers and allows
# double-hyphens used to denote negative three-digit numbers ("--120--100-0").
_TEST_DISTANCE_PATTERN = r"(-{0,2}[\d.]+)-(-{0,2}[\d.]+)(?:-(-{0,2}[\d.]+))?"
_TRIAL_ID_COLUMNS = [
    "Date",
    "athlete_name",
    "test_name",
    "start_distance",
    "split_distance",
    "end_distance",
]


def _normalized_columns(df):
    columns = [
        "Date",
        "Split",
        "Finish",
        "athlete_name",
        "test_name",
        "start_distance",
        "split_distance",
        "end_distance",
    ]
    return columns + [column for column in ("partition",) if column in df.columns]


def _parse_trial_date(df):
    return df.withColumn(
        "Date",
        sf.coalesce(
            sf.to_timestamp("Date", "yyyy/MM/dd HH:mm:ss"),
            sf.to_timestamp("Date", "yyyy/MM/dd"),
        ),
    )


def _prefer_latest_trial_versions(df):
    """Keep the newest Bronze version when a previously ingested trial is corrected."""
    if "partition" not in df.columns:
        return df.dropDuplicates()

    latest = Window.partitionBy(*_TRIAL_ID_COLUMNS).orderBy(
        sf.col("partition").desc()
    )
    return (
        df.withColumn("_trial_version_rank", sf.row_number().over(latest))
        .filter(sf.col("_trial_version_rank") == 1)
        .drop("_trial_version_rank", "partition")
    )


def _normalize_v1_format(df):
    """Normalize V1 rows that store athlete+distances in Comment."""
    df = (
        df.withColumn(
            "athlete_name",
            sf.regexp_extract("Comment", _V1_COMMENT_PATTERN, 1),
        )
        .withColumn(
            "start_distance",
            sf.regexp_extract("Comment", _V1_COMMENT_PATTERN, 2).cast("double"),
        )
        .withColumn(
            "split_distance",
            sf.regexp_extract("Comment", _V1_COMMENT_PATTERN, 3).cast("double"),
        )
        .withColumn(
            "end_distance",
            sf.regexp_extract("Comment", _V1_COMMENT_PATTERN, 4).cast("double"),
        )
        .withColumn(
            "test_name",
            sf.when(sf.col("start_distance") > 1, sf.lit("Carrera lanzada")).otherwise(
                sf.lit("Carrera")
            ),
        )
    )
    return _parse_trial_date(df).select(*_normalized_columns(df))


def _normalize_v2_format(df, distance_map, warn_fn):
    """Normalize V2 format (Athlete/Test columns) and extract distances.

    Embedded nn-nn(-nn) in the test name takes priority over distance_map
    lookup. Warn on unmatched tests. When an embedded pattern is present the
    numeric expression is removed from `test_name`.
    """
    df = df.withColumn(
        "test_name",
        sf.regexp_replace("Test", r"(?i)^Carre\s+tabla", "Carrera tabla"),
    ).withColumn("athlete_name", sf.col("Athlete"))

    raw1 = sf.regexp_extract(sf.col("test_name"), _TEST_DISTANCE_PATTERN, 1)
    raw2 = sf.regexp_extract(sf.col("test_name"), _TEST_DISTANCE_PATTERN, 2)
    raw3 = sf.regexp_extract(sf.col("test_name"), _TEST_DISTANCE_PATTERN, 3)
    has_embedded = raw1 != sf.lit("")
    has_split = raw3 != sf.lit("")

    # If only two numbers are embedded interpret them as start and end:
    # start - end (split_distance == None). When three are present use them as
    # start - split - end. Allow leading "--" in negative large numbers.
    embedded_start = sf.regexp_replace(raw1, "^--", "-").cast("double")
    embedded_split = sf.when(
        has_split, sf.regexp_replace(raw2, "^--", "-").cast("double")
    ).otherwise(sf.lit(None).cast("double"))
    embedded_end = sf.when(has_split, sf.regexp_replace(raw3, "^--", "-").cast("double")).otherwise(
        sf.regexp_replace(raw2, "^--", "-").cast("double")
    )

    map_start = sf.lit(None).cast("double")
    map_split = sf.lit(None).cast("double")
    map_end = sf.lit(None).cast("double")
    for pattern, (start, split, end) in distance_map.items():
        cond = sf.lower(sf.col("test_name")).contains(pattern)
        map_start = sf.when(cond, sf.lit(float(start))).otherwise(map_start)
        map_split = sf.when(cond, sf.lit(float(split))).otherwise(map_split)
        map_end = sf.when(cond, sf.lit(float(end))).otherwise(map_end)

    df = (
        df.withColumn("start_distance", sf.when(has_embedded, embedded_start).otherwise(map_start))
        .withColumn("split_distance", sf.when(has_embedded, embedded_split).otherwise(map_split))
        .withColumn("end_distance", sf.when(has_embedded, embedded_end).otherwise(map_end))
        .withColumn(
            "test_name",
            sf.when(
                has_embedded,
                sf.trim(
                    sf.regexp_replace(sf.col("test_name"), r"\s*" + _TEST_DISTANCE_PATTERN, "")
                ),
            ).otherwise(sf.col("test_name")),
        )
    )

    unmatched = (
        df.filter(sf.col("start_distance").isNull()).select("test_name").distinct().collect()
    )
    for row in unmatched:
        warn_fn(
            f"[sprint_trials] Unrecognized test name '{row['test_name']}': distances set to null"
        )

    return _parse_trial_date(df).select(*_normalized_columns(df))


def _bronze_dir() -> str:
    return str(config.path("bronze"))


def _read_bronze(date: Optional[str] = None):
    entity_dir = os.path.join(_bronze_dir(), "sprint_trials")
    if date:
        return CSVConnector().run(entity_dir, date=date, mode="exact", sep=",")
    return CSVConnector().run(entity_dir, mode="all", sep=",")


class SprintTrialsFlow(BaseFlow):
    name = "sprint_trials"
    help = "Sprint Trials medallion pipeline (Bronze -> Silver -> Gold)"

    def __init__(self) -> None:
        super().__init__()
        self.task_bronze = self.make_task(self._ingest, task_name="sprint_trials_bronze")
        self.task_silver = self.make_task(self._silver, task_name="sprint_trials_silver")
        self.task_gold = self.make_task(self._gold, task_name="sprint_trials_gold")
        self.task_export = self.make_task(self._export_gold, task_name="sprint_trials_export")

    def _ingest(
        self,
        raw_base: Optional[str] = None,
        bronze_base: Optional[str] = None,
    ) -> List[str]:
        ingestor = RawFileIngestor("sprint_trials", raw_base=raw_base, bronze_base=bronze_base)
        paths = ingestor.run()
        logger.info(f"[sprint_trials] bronze: {len(paths)} new file(s)")
        return paths

    def _silver(self, date: Optional[str] = None) -> Any:
        silver_steps = SPRINT_TRIALS_STEPS["sprint_trials"]["silver"]
        df = _read_bronze(date)
        try:
            empty = df.isEmpty()
        except Exception:
            try:
                empty = df.rdd.isEmpty()
            except Exception:
                empty = False

        if empty:
            logger.warning("[sprint_trials] Bronze is empty — skipping Silver.")
            return df

        if "Athlete" not in df.columns:
            normalized = _normalize_v1_format(df)
        else:
            v1_df = df.filter(sf.col("Athlete").isNull())
            v2_df = df.filter(sf.col("Athlete").isNotNull())
            normalized = _normalize_v1_format(v1_df).unionByName(
                _normalize_v2_format(v2_df, DISTANCE_MAP, logger.warning)
            )

        normalized = _prefer_latest_trial_versions(normalized)
        for step in silver_steps:
            normalized = step.run(normalized, "sprint_trials")
        normalized = normalized.withColumn("_updated_at", sf.current_timestamp())
        row_count = normalized.count()
        DeltaSink().run(normalized, table="silver.sprint_trials", mode="overwrite")
        logger.info(f"[sprint_trials] Silver: {row_count} rows")
        return normalized

    def _gold(self, df: Any) -> Dict[str, Any]:
        for step in SPRINT_TRIALS_STEPS["sprint_trials"]["gold"]:
            df = step.run(df, "sprint_trials")
        trials, segments = build_sprint_gold(df)
        DeltaSink().run(trials, table="gold.sprint_trials", mode="overwrite")
        DeltaSink().run(segments, table="gold.sprint_segments", mode="overwrite")
        logger.info("[sprint_trials] Gold trial and segment tables overwritten")
        return {"trials": trials, "segments": segments}

    def _export_gold(
        self,
        df: Any,
        export_filename: str,
        export_profile: Optional[str] = None,
    ) -> str:
        dest = self.resolve_export_destination(export_filename, profile=export_profile)
        JSONSink().run(df, dest, partitions=None, format="json")
        logger.info(
            f"[sprint_trials] exported Gold to JSON: {dest} "
            f"(profile={export_profile or config.export_profile})"
        )
        return dest

    def run(
        self,
        layers: Optional[List[str]] = None,
        date: Optional[str] = None,
        export: bool = False,
        export_profile: Optional[str] = None,
        emit_metrics: bool = True,
        dependencies: bool = True,
    ) -> Dict[str, Any]:
        _layers = set(layers or ALL_LAYERS)
        bronze_paths = silver_df = gold_df = None

        if "bronze" in _layers:
            bronze_paths = self.task_bronze()

        if "silver" in _layers:
            silver_df = self.task_silver(date)

        if "gold" in _layers:
            source = config.get_spark().table("silver.sprint_trials")
            gold_df = self.task_gold(source)

        if export and gold_df is not None:
            for key, filename_key in (
                ("trials", "sprint_trials"),
                ("segments", "sprint_segments"),
            ):
                export_df = gold_df[key]
                self.task_export(
                    export_df,
                    EXPORT_FILENAMES[filename_key],
                    export_profile,
                )

        logger.info(f"[sprint_trials] layers {sorted(_layers)} complete")
        self.publish_run_summary(
            title="sprint_trials run summary",
            details={
                "layers": sorted(_layers),
                "export": export,
                "export_profile": export_profile or config.export_profile,
            },
            emit_metrics=emit_metrics,
        )
        if dependencies:
            self._cascade(layers)
        return {"bronze": bronze_paths, "silver": silver_df, "gold": gold_df}

    def add_subparser(self, sub: Any) -> None:
        p = sub.add_parser(self.name.replace("_", "-"), help=self.help)
        p.add_argument(
            "--layer",
            dest="layers",
            nargs="+",
            choices=list(ALL_LAYERS),
            default=None,
            metavar="LAYER",
            help="Layers to run (bronze silver gold). Defaults to all three.",
        )
        p.add_argument("--date", default=None, help="Bronze partition date YYYYMMDD")
        p.add_argument("--export", action="store_true", default=False)
        p.add_argument("--no-dependencies", dest="dependencies", action="store_false", default=True)
        p.set_defaults(func=self._run_from_args)

    def _run_from_args(self, args: argparse.Namespace) -> int:
        self.run(layers=args.layers, date=args.date, export=args.export, dependencies=args.dependencies)
        return 0


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        prog="sprint_trials_etl", description="Sprint Trials medallion pipeline"
    )
    parser.add_argument(
        "--layer",
        dest="layers",
        nargs="+",
        choices=list(ALL_LAYERS),
        default=None,
        metavar="LAYER",
        help="Layers to run (bronze silver gold). Defaults to all three.",
    )
    parser.add_argument(
        "--date", default=None, help="Bronze partition date YYYYMMDD (silver/gold only)"
    )
    parser.add_argument("--export", action="store_true", default=False)
    parser.add_argument("--no-dependencies", dest="dependencies", action="store_false", default=True)
    args = parser.parse_args()

    SprintTrialsFlow().run(
        layers=args.layers,
        date=args.date,
        export=args.export,
        dependencies=args.dependencies,
    )

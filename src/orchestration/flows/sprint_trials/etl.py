"""Sprint Trials full ETL pipeline: Bronze → Silver → Gold.

Usage
-----
    uv run python -m src.orchestration.flows.sprint_trials.etl
    uv run python -m src.orchestration.flows.sprint_trials.etl --layer bronze
    uv run python -m src.orchestration.flows.sprint_trials.etl --layer silver gold
    uv run python -m src.orchestration.flows.sprint_trials.etl --layer silver gold --date 20251117
"""
from __future__ import annotations

import argparse
import os
from datetime import datetime
from typing import Any, Callable, Dict, List, Optional

import pyspark.sql.functions as sf
from loguru import logger

try:
    from ...core.base_flow import BaseFlow, ALL_LAYERS
    from .queries import SPRINT_TRIALS_STEPS, DISTANCE_MAP
    from ....connectors.sources.csv import CSVConnector
    from ....connectors.sinks.delta import DeltaSink
    from ....connectors.sinks.json import JSONSink
    from ....etl.raw_ingestor import RawFileIngestor
    from ....utils.config import config
except Exception:
    from src.orchestration.core.base_flow import BaseFlow, ALL_LAYERS                        # type: ignore
    from src.orchestration.flows.sprint_trials.queries import SPRINT_TRIALS_STEPS, DISTANCE_MAP  # type: ignore
    from src.connectors.sources.csv import CSVConnector                                      # type: ignore
    from src.connectors.sinks.delta import DeltaSink                                         # type: ignore
    from src.connectors.sinks.json import JSONSink                                           # type: ignore
    from src.etl.raw_ingestor import RawFileIngestor                                         # type: ignore
    from src.utils.config import config                                                       # type: ignore

_V1_COMMENT_PATTERN = r"^(.+?)[ \t]+([0-9]+)-([0-9]+)-([0-9]+)$"
_TEST_DISTANCE_PATTERN = r"(-{0,2}[\d.]+)-(-{0,2}[\d.]+)(?:-(-{0,2}[\d.]+))?"


def _normalize_v1_format(df):
    df = df.withColumn("athlete_name",
                        sf.regexp_extract("Comment", _V1_COMMENT_PATTERN, 1)) \
            .withColumn("start_distance",
                        sf.regexp_extract("Comment", _V1_COMMENT_PATTERN, 2).cast("double")) \
            .withColumn("split_distance",
                        sf.regexp_extract("Comment", _V1_COMMENT_PATTERN, 3).cast("double")) \
            .withColumn("end_distance",
                        sf.regexp_extract("Comment", _V1_COMMENT_PATTERN, 4).cast("double")) \
            .withColumn("test_name",
                        sf.when(sf.col("start_distance") > 1, sf.lit("Carrera lanzada"))
                            .otherwise(sf.lit("Carrera")))
    return df.select(
        "Date", "Split", "Finish",
        "athlete_name", "test_name",
        "start_distance", "split_distance", "end_distance",
    )


def _normalize_v2_format(df, distance_map, warn_fn):
    """Normalize Test name and assign distances. Embedded nn-nn-nn in test name
    takes priority over distance_map lookup. Warn on unmatched tests."""
    df = df.withColumn(
        "test_name",
        sf.regexp_replace("Test", r"(?i)^Carre\s+tabla", "Carrera tabla"),
    ).withColumn("athlete_name", sf.col("Athlete"))

    raw1 = sf.regexp_extract(sf.col("test_name"), _TEST_DISTANCE_PATTERN, 1)
    raw2 = sf.regexp_extract(sf.col("test_name"), _TEST_DISTANCE_PATTERN, 2)
    raw3 = sf.regexp_extract(sf.col("test_name"), _TEST_DISTANCE_PATTERN, 3)
    has_embedded = raw1 != sf.lit("")
    has_split = raw3 != sf.lit("")

    embedded_start = sf.regexp_replace(raw1, "^--", "-").cast("double")
    embedded_split = sf.when(has_split, sf.regexp_replace(raw2, "^--", "-").cast("double")).otherwise(sf.lit(None).cast("double"))
    embedded_end   = sf.when(has_split, sf.regexp_replace(raw3, "^--", "-").cast("double")).otherwise(sf.regexp_replace(raw2, "^--", "-").cast("double"))

    map_start = sf.lit(None).cast("double")
    map_split = sf.lit(None).cast("double")
    map_end   = sf.lit(None).cast("double")
    for pattern, (start, split, end) in distance_map.items():
        cond = sf.lower(sf.col("test_name")).contains(pattern)
        map_start = sf.when(cond, sf.lit(float(start))).otherwise(map_start)
        map_split = sf.when(cond, sf.lit(float(split))).otherwise(map_split)
        map_end   = sf.when(cond, sf.lit(float(end))).otherwise(map_end)

    df = (
        df
        .withColumn("start_distance", sf.when(has_embedded, embedded_start).otherwise(map_start))
        .withColumn("split_distance", sf.when(has_embedded, embedded_split).otherwise(map_split))
        .withColumn("end_distance",   sf.when(has_embedded, embedded_end).otherwise(map_end))
        .withColumn(
            "test_name",
            sf.when(
                has_embedded,
                sf.trim(sf.regexp_replace(sf.col("test_name"), r"\s*" + _TEST_DISTANCE_PATTERN, "")),
            ).otherwise(sf.col("test_name")),
        )
    )

    unmatched = (
        df.filter(sf.col("start_distance").isNull())
          .select("test_name")
          .distinct()
          .collect()
    )
    for row in unmatched:
        warn_fn(
            f"[sprint_trials] Unrecognized test name '{row['test_name']}': distances set to null"
        )

    return df.select(
        "Date", "Split", "Finish",
        "athlete_name", "test_name",
        "start_distance", "split_distance", "end_distance",
    )


def _bronze_dir() -> str:
    return config.paths["bronze"]


def _read_bronze(date: Optional[str] = None):
    entity_dir = os.path.join(_bronze_dir(), "sprint_trials")
    if date:
        return CSVConnector().run(entity_dir, date=date, mode="exact")
    return CSVConnector().run(entity_dir, mode="all")


class SprintTrialsFlow(BaseFlow):
    name = "sprint_trials"
    help = "Sprint Trials medallion pipeline (Bronze -> Silver -> Gold)"

    def __init__(self) -> None:
        super().__init__()
        self.task_bronze = self.make_task(self._ingest, task_name="sprint_trials_bronze")
        self.task_silver = self.make_task(self._silver, task_name="sprint_trials_silver")
        self.task_gold   = self.make_task(self._gold,   task_name="sprint_trials_gold")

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
        if df.isEmpty():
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

        for step in silver_steps:
            normalized = step.run(normalized, "sprint_trials")
        normalized = normalized.dropDuplicates()
        ts = datetime.now().isoformat()
        normalized = (
            normalized
            .withColumn("_layer", sf.lit("silver"))
            .withColumn("_validated_at", sf.lit(ts))
        )
        row_count = normalized.count()
        DeltaSink().run(normalized, table="silver.sprint_trials", mode="append")
        logger.info(f"[sprint_trials] Silver: {row_count} rows")
        return normalized

    def _gold(self, df: Any) -> Any:
        gold_steps = SPRINT_TRIALS_STEPS["sprint_trials"]["gold"]
        if df.isEmpty():
            logger.warning("[sprint_trials] Silver is empty — skipping Gold.")
            return df
        for step in gold_steps:
            df = step.run(df, "sprint_trials")
        ts = datetime.now().isoformat()
        df = (
            df.withColumn("_layer", sf.lit("gold"))
              .withColumn("_transformed_at", sf.lit(ts))
        )
        row_count = df.count()
        DeltaSink().run(df, table="gold.sprint_trials", mode="overwrite")
        logger.info(f"[sprint_trials] Gold: {row_count} rows")
        return df

    def run(
        self,
        layers: Optional[List[str]] = None,
        date: Optional[str] = None,
        export: bool = False,
    ) -> Dict[str, Any]:
        _layers = set(layers or ALL_LAYERS)
        bronze_paths = silver_df = gold_df = None

        if "bronze" in _layers:
            bronze_paths = self.task_bronze()

        if "silver" in _layers:
            silver_df = self.task_silver(date)

        if "gold" in _layers:
            source = silver_df if silver_df is not None else config.get_spark().table("silver.sprint_trials")
            gold_df = self.task_gold(source)

        if export and gold_df is not None and not gold_df.isEmpty():
            gold_path = config.paths["gold"]
            dest = os.path.join(gold_path, "sprint_trials", "sprint_trials_final")
            JSONSink().run(gold_df, dest)
            logger.info(f"[sprint_trials] exported Gold to JSON: {dest}")

        logger.info(f"[sprint_trials] layers {sorted(_layers)} complete")
        return {"bronze": bronze_paths, "silver": silver_df, "gold": gold_df}

    def add_subparser(self, sub: Any) -> None:
        p = sub.add_parser(self.name.replace("_", "-"), help=self.help)
        p.add_argument(
            "--layer", dest="layers", nargs="+",
            choices=list(ALL_LAYERS), default=None, metavar="LAYER",
            help="Layers to run (bronze silver gold). Defaults to all three.",
        )
        p.add_argument("--date", default=None, help="Bronze partition date YYYYMMDD")
        p.add_argument("--export", action="store_true", default=False)
        p.set_defaults(func=self._run_from_args)

    def _run_from_args(self, args: argparse.Namespace) -> int:
        self.run(layers=args.layers, date=args.date, export=args.export)
        return 0


sprint_trials_etl_flow: Callable = SprintTrialsFlow()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(prog="sprint_trials_etl", description="Sprint Trials medallion pipeline")
    parser.add_argument(
        "--layer", dest="layers", nargs="+", choices=list(ALL_LAYERS),
        default=None, metavar="LAYER",
        help="Layers to run (bronze silver gold). Defaults to all three.",
    )
    parser.add_argument("--date", default=None, help="Bronze partition date YYYYMMDD (silver/gold only)")
    parser.add_argument("--export", action="store_true", default=False)
    args = parser.parse_args()

    sprint_trials_etl_flow(layers=args.layers, date=args.date, export=args.export)

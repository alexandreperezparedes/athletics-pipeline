"""Athletes full ETL pipeline: Bronze -> Silver (alias lookup) -> Gold (dim).

Produces:
    silver.athletes  - (athlete_id, alias, alias_normalized, alias_source)
    gold.athletes    - canonical dimension (one row per registered athlete)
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
    from ....connectors.sources.csv import CSVConnector
    from ....connectors.sinks.delta import DeltaSink
    from ....etl.raw_ingestor import RawFileIngestor
    from ....utils.config import config
except Exception:
    from src.orchestration.core.base_flow import BaseFlow, ALL_LAYERS  # type: ignore
    from src.connectors.sources.csv import CSVConnector                # type: ignore
    from src.connectors.sinks.delta import DeltaSink                   # type: ignore
    from src.etl.raw_ingestor import RawFileIngestor                   # type: ignore
    from src.utils.config import config                                 # type: ignore


class AthletesFlow(BaseFlow):
    name = "athletes"
    help = "Athletes dimension pipeline (Bronze -> Silver alias lookup -> Gold dim)"
    dependants: List[Any] = []  # populated after class definition

    @staticmethod
    def _sprint_trials_factory():
        try:
            from ..sprint_trials.etl import SprintTrialsFlow
        except Exception:
            from src.orchestration.flows.sprint_trials.etl import SprintTrialsFlow  # type: ignore
        return SprintTrialsFlow()

    @staticmethod
    def _adr_factory():
        try:
            from ..adr.etl import AdrFlow
        except Exception:
            from src.orchestration.flows.adr.etl import AdrFlow  # type: ignore
        return AdrFlow()

    def __init__(self) -> None:
        super().__init__()
        self.task_bronze = self.make_task(self._ingest, task_name="athletes_bronze")
        self.task_silver = self.make_task(self._silver, task_name="athletes_silver")
        self.task_gold   = self.make_task(self._gold,   task_name="athletes_gold")

    def _ingest(
        self,
        raw_base: Optional[str] = None,
        bronze_base: Optional[str] = None,
    ) -> List[str]:
        ingestor = RawFileIngestor("athletes", raw_base=raw_base, bronze_base=bronze_base)
        paths = ingestor.run()
        logger.info(f"[athletes] bronze: {len(paths)} new file(s)")
        return paths

    @staticmethod
    def _explode_aliases(df, normalize_udf):
        """Build the per-alias-row DataFrame from the wide roster CSV.

        Output columns: athlete_id, alias, alias_source, alias_normalized.
        """
        try:
            from ....etl.steps import (
                ExplodeArrayStep, SplitArrayStep, SplitArraySpec, UnpivotStep,
            )
        except Exception:
            from src.etl.steps import (  # type: ignore
                ExplodeArrayStep, SplitArrayStep, SplitArraySpec, UnpivotStep,
            )

        # Path 1: pipe-separated 'aliases' column -> one row per alias
        aliases_path = SplitArrayStep([
            SplitArraySpec(
                source="aliases",
                separator="\\|",
                element_dtype="string",
                alias="aliases_arr",
            ),
        ]).run(df.select("id", "aliases"), "athletes")
        aliases_path = ExplodeArrayStep(
            source="aliases_arr", alias="alias",
        ).run(aliases_path, "athletes")
        aliases_path = aliases_path.filter(
            sf.col("alias").isNotNull() & (sf.trim(sf.col("alias")) != "")
        )
        aliases_path = aliases_path.withColumn("alias_source", sf.lit("aliases"))

        # Path 2: unpivot the four name-bearing columns
        name_cols = ["name_viz", "full_name", "name", "lastname"]
        unpivot_path = UnpivotStep(
            id_columns=["id"],
            value_columns=name_cols,
            var_name="alias_source",
            value_name="alias",
        ).run(df.select("id", *name_cols), "athletes")
        unpivot_path = unpivot_path.filter(
            sf.col("alias").isNotNull() & (sf.trim(sf.col("alias")) != "")
        )

        # Path 3: synthetic 'name_lastname' concat
        concat_path = (
            df.select(
                "id",
                sf.concat_ws(" ", sf.col("name"), sf.col("lastname")).alias("alias"),
            )
            .filter(sf.col("alias").isNotNull() & (sf.trim(sf.col("alias")) != ""))
            .withColumn("alias_source", sf.lit("name_lastname"))
        )

        unioned = (
            aliases_path.select("id", "alias", "alias_source")
            .unionByName(unpivot_path.select("id", "alias", "alias_source"))
            .unionByName(concat_path.select("id", "alias", "alias_source"))
        )

        return (
            unioned
            .withColumn("alias_normalized", normalize_udf(sf.col("alias")))
            .withColumnRenamed("id", "athlete_id")
            .dropDuplicates(["athlete_id", "alias_normalized"])
        )

    def _silver(
        self,
        date: Optional[str] = None,
        bronze_base: Optional[str] = None,
    ) -> Any:
        from pyspark.sql.types import StringType
        try:
            from ....utils.text import normalize_name
        except Exception:
            from src.utils.text import normalize_name  # type: ignore

        normalize_udf = sf.udf(normalize_name, StringType())
        entity_dir = os.path.join(bronze_base or config.paths["bronze"], "athletes")

        if date:
            df = CSVConnector().run(entity_dir, date=date, mode="exact", sep=";")
        else:
            df = CSVConnector().run(entity_dir, mode="latest", sep=";")

        if df.isEmpty():
            logger.warning("[athletes] Bronze is empty - skipping Silver.")
            return df

        exploded = self._explode_aliases(df, normalize_udf)
        ts = datetime.now().isoformat()
        exploded = (
            exploded
            .withColumn("_layer", sf.lit("silver"))
            .withColumn("_validated_at", sf.lit(ts))
        )
        DeltaSink().run(exploded, table="silver.athletes", mode="overwrite")
        logger.info(f"[athletes] Silver: {exploded.count()} alias rows")
        return exploded

    def _gold(
        self,
        date: Optional[str] = None,
        bronze_base: Optional[str] = None,
    ) -> Any:
        try:
            from .queries import ATHLETES_STEPS
        except Exception:
            from src.orchestration.flows.athletes.queries import ATHLETES_STEPS  # type: ignore

        gold_steps = ATHLETES_STEPS["athletes"]["gold"]
        entity_dir = os.path.join(bronze_base or config.paths["bronze"], "athletes")

        if date:
            df = CSVConnector().run(entity_dir, date=date, mode="exact", sep=";")
        else:
            df = CSVConnector().run(entity_dir, mode="latest", sep=";")

        if df.isEmpty():
            logger.warning("[athletes] Bronze is empty - skipping Gold.")
            return df

        # Drop the wide aliases column (lives in silver), keep dim columns
        for column in ("aliases", "_source_file", "_ingest_timestamp"):
            if column in df.columns:
                df = df.drop(column)

        for step in gold_steps:
            df = step.run(df, "athletes")

        ts = datetime.now().isoformat()
        df = (
            df.withColumn("_layer", sf.lit("gold"))
              .withColumn("_transformed_at", sf.lit(ts))
        )
        DeltaSink().run(df, table="gold.athletes", mode="overwrite")
        logger.info(f"[athletes] Gold: {df.count()} rows")
        return df

    def run(
        self,
        layers: Optional[List[str]] = None,
        date: Optional[str] = None,
        export: bool = False,
        raw_base: Optional[str] = None,
        bronze_base: Optional[str] = None,
    ) -> Dict[str, Any]:
        _layers = set(layers or ALL_LAYERS)
        bronze_paths = silver_df = gold_df = None

        if "bronze" in _layers:
            bronze_paths = self.task_bronze(raw_base=raw_base, bronze_base=bronze_base)

        if "silver" in _layers:
            silver_df = self.task_silver(date, bronze_base)

        if "gold" in _layers:
            gold_df = self.task_gold(date, bronze_base)

        logger.info(f"[athletes] layers {sorted(_layers)} complete")
        return {"bronze": bronze_paths, "silver": silver_df, "gold": gold_df}

    def add_subparser(self, sub: Any) -> None:
        p = sub.add_parser(self.name, help=self.help)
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


# Wire dependants after class definition to avoid circular imports at module load.
try:
    from ...core.base_flow import Dependant  # noqa: E402
except Exception:
    from src.orchestration.core.base_flow import Dependant  # type: ignore  # noqa: E402

AthletesFlow.dependants = [
    Dependant(AthletesFlow._sprint_trials_factory, triggered_by_layer="silver", layers_to_run=["gold"]),
    Dependant(AthletesFlow._adr_factory,           triggered_by_layer="silver", layers_to_run=["gold"]),
]


athletes_etl_flow: Callable = AthletesFlow()

"""Athletes full ETL pipeline: Bronze -> Silver (alias lookup) -> Gold (dim).

Produces:
    silver.athletes  - (athlete_id, alias, alias_normalized, alias_source)
    gold.athletes    - canonical dimension (one row per registered athlete)
"""
from __future__ import annotations

import argparse
import os
from datetime import datetime
from typing import Any, Dict, List, Optional

import pyspark.sql.functions as sf
from loguru import logger

from ...core.base_flow import BaseFlow, ALL_LAYERS, EXPORT_FILENAMES
from ....connectors.sources.csv import CSVConnector
from ....connectors.sinks.delta import DeltaSink
from ....connectors.sinks.json import JSONSink
from ....etl.raw_ingestor import RawFileIngestor
from ....utils.config import config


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

    @staticmethod
    def _rfea_ranking_factory():
        try:
            from ..rfea_ranking.etl import RfeaRankingFlow
        except Exception:
            from src.orchestration.flows.rfea_ranking.etl import RfeaRankingFlow  # type: ignore
        return RfeaRankingFlow()

    @staticmethod
    def _chronojump_factory():
        try:
            from ..chronojump.etl import ChronojumpFlow
        except Exception:
            from src.orchestration.flows.chronojump.etl import ChronojumpFlow  # type: ignore
        return ChronojumpFlow()

    def __init__(self) -> None:
        super().__init__()
        self.task_bronze = self.make_task(self._ingest, task_name="athletes_bronze")
        self.task_silver = self.make_task(self._silver, task_name="athletes_silver")
        self.task_gold = self.make_task(self._gold, task_name="athletes_gold")
        self.task_export = self.make_task(self._export_gold, task_name="athletes_export")

    def _ingest(
        self,
        raw_base: Optional[str] = None,
        bronze_base: Optional[str] = None,
    ) -> List[str]:
        ingestor = RawFileIngestor("athletes", raw_base=raw_base, bronze_base=bronze_base)
        paths = ingestor.run()
        logger.info(f"[athletes] bronze: {len(paths)} new file(s)")
        return paths

    def _silver(
        self,
        date: Optional[str] = None,
        bronze_base: Optional[str] = None,
    ) -> Any:
        from .queries import ATHLETES_STEPS

        silver_steps = ATHLETES_STEPS["athletes"]["silver"]
        bronze_root = config.resolve_path(bronze_base) if bronze_base else config.path("bronze")
        entity_dir = os.path.join(bronze_root, "athletes")

        if date:
            df = CSVConnector().run(entity_dir, date=date, mode="exact", sep=";")
        else:
            df = CSVConnector().run(entity_dir, mode="latest", sep=";")

        if df.isEmpty():
            logger.warning("[athletes] Bronze is empty - skipping Silver.")
            return df

        for step in silver_steps:
            df = step.run(df, "athletes")
        df = df.dropDuplicates(["athlete_id", "alias_normalized"])
        df = df.withColumn("_updated_at", sf.lit(datetime.now().isoformat()))

        DeltaSink().run(df, table="silver.athletes", mode="overwrite")
        logger.info(f"[athletes] Silver: {df.count()} alias rows")
        return df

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
        bronze_root = config.resolve_path(bronze_base) if bronze_base else config.path("bronze")
        entity_dir = os.path.join(bronze_root, "athletes")

        if date:
            df = CSVConnector().run(entity_dir, date=date, mode="exact", sep=";")
        else:
            df = CSVConnector().run(entity_dir, mode="latest", sep=";")

        if df.isEmpty():
            logger.warning("[athletes] Bronze is empty - skipping Gold.")
            return df

        for step in gold_steps:
            df = step.run(df, "athletes")

        DeltaSink().run(df, table="gold.athletes", mode="overwrite")
        logger.info(f"[athletes] Gold: {df.count()} rows")
        return df

    def _export_gold(
        self,
        df: Any,
        export_filename: str,
        export_profile: Optional[str] = None,
    ) -> str:
        dest = self.resolve_export_destination(export_filename, profile=export_profile)
        JSONSink().run(df, dest, partitions=None, format="json")
        logger.info(
            f"[athletes] exported Gold to JSON: {dest} "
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

        if (
            export
            and gold_df is not None
            and not getattr(gold_df, "isEmpty", lambda: gold_df.rdd.isEmpty())()
        ):
            self.task_export(gold_df, EXPORT_FILENAMES["athletes"], export_profile)

        logger.info(f"[athletes] layers {sorted(_layers)} complete")
        self.publish_run_summary(
            title="athletes run summary",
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
        p = sub.add_parser(self.name, help=self.help)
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


# Wire dependants after class definition to avoid circular imports at module load.
from ...core.base_flow import Dependant  # noqa: E402

AthletesFlow.dependants = [
    Dependant(
        AthletesFlow._sprint_trials_factory, triggered_by_layer="silver", layers_to_run=["gold"]
    ),
    Dependant(AthletesFlow._adr_factory, triggered_by_layer="silver", layers_to_run=["gold"]),
    Dependant(
        AthletesFlow._rfea_ranking_factory, triggered_by_layer="silver", layers_to_run=["gold"]
    ),
    Dependant(AthletesFlow._chronojump_factory, triggered_by_layer="silver", layers_to_run=["gold"]),
]


if __name__ == "__main__":
    parser = argparse.ArgumentParser(prog="athletes_etl", description="Athletes dimension pipeline")
    parser.add_argument(
        "--layer",
        dest="layers",
        nargs="+",
        choices=list(ALL_LAYERS),
        default=None,
        metavar="LAYER",
        help="Layers to run (bronze silver gold). Defaults to all three.",
    )
    parser.add_argument("--date", default=None, help="Bronze partition date YYYYMMDD")
    parser.add_argument("--export", action="store_true", default=False)
    parser.add_argument("--no-dependencies", dest="dependencies", action="store_false", default=True)
    args = parser.parse_args()

    AthletesFlow().run(
        layers=args.layers,
        date=args.date,
        export=args.export,
        dependencies=args.dependencies,
    )

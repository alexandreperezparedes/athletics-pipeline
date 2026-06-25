"""
ADR encoder ETL pipeline: Bronze -> Silver -> Gold.

Authenticates against the ``adr-encoder`` Firebase project, fetches every
default non-jump Firestore collection listed in ``ADR_STEPS``, then promotes
each through the medallion stack. Jumping sessions are owned by ``adr-jumps``.

Usage
-----
    uv run python -m src.orchestration.flows.adr.etl
    uv run python -m src.orchestration.flows.adr.etl --layer bronze
    uv run python -m src.orchestration.flows.adr.etl --layer silver
    uv run python -m src.orchestration.flows.adr.etl --layer silver gold --date 20260101
    uv run python -m src.orchestration.flows.adr.etl --collection entrenamientos
"""
from __future__ import annotations

import argparse
import os
from datetime import datetime
from typing import Any, Dict, List, Optional

import pyspark.sql.functions as sf
from dotenv import load_dotenv
from loguru import logger

load_dotenv()

from ...core.base_flow import (
    BaseFlow,
    ALL_LAYERS,
    EXPORT_FILENAMES,
)
from .queries import ADR_STEPS
from ....connectors.sources.firebase import FirebaseConnector
from ....connectors.sources.json import JsonConnector
from ....connectors.sinks.delta import DeltaSink
from ....connectors.sinks.json import JSONSink
from ....utils.config import config
from ..exercises.etl import ExercisesFlow


BRONZE_BATCH_SIZE = 5000
TABLES_TO_NOT_PROMOTE = {"jumping_sessions"}
DEFAULT_ADR_COLLECTIONS = ["encoder_sessions", "progress", "velocity_profiles"]


def _entity_dir(collection: str) -> str:
    return os.path.join(config.path("bronze"), "adr", collection)


def _read_bronze(collection: str, date: Optional[str] = None):
    entity_dir = _entity_dir(collection)
    if date:
        return JsonConnector().run(entity_dir, date=date, mode="exact")
    return JsonConnector().run(entity_dir, mode="latest")


class AdrFlow(BaseFlow):
    name = "adr"
    help = "ADR encoder/progress/profile pipeline (Bronze -> Silver -> Gold)"

    def __init__(self) -> None:
        super().__init__()
        self.task_bronze = self.make_task(self._ingest, task_name="adr_bronze")
        self.task_silver = self.make_task(self._silver, task_name="adr_silver")
        self.task_gold = self.make_task(self._gold, task_name="adr_gold")
        self.task_export = self.make_task(
            self._export_collection, task_name="adr_export_collection"
        )

    def _ingest(self, collection: str, user: str, password: str) -> str:
        source_collection = ADR_STEPS[collection]["source_collection"]
        connector = FirebaseConnector(user=user, password=password, project="adr")
        records = connector.run(source_collection)

        now = datetime.now()
        records = [
            {
                **record,
                "_ingest_timestamp": now.isoformat(),
                "_source": "adr_firebase",
            }
            for record in records
        ]

        partition_date = now.strftime("%Y%m%d")
        time_suffix = now.strftime("%H%M%S")
        sink = JSONSink()
        batches = [
            records[i : i + BRONZE_BATCH_SIZE]
            for i in range(0, max(len(records), 1), BRONZE_BATCH_SIZE)
        ]
        partition_dir = None

        for batch_index, batch in enumerate(batches):
            dest = os.path.join(
                _entity_dir(collection),
                f"{time_suffix}_part{batch_index:04d}.jsonl",
            )
            path = sink.run(batch, dest, partitions={"partition": partition_date})
            if partition_dir is None:
                partition_dir = os.path.dirname(path)

        logger.info(
            f"[{collection}] bronze: {len(records)} records → {len(batches)} file(s) in {partition_dir}"
        )
        return partition_dir

    def _silver(self, collection: str, date: Optional[str] = None) -> Any:
        silver_steps = ADR_STEPS[collection]["silver"]
        df = _read_bronze(collection, date)
        if df.isEmpty():
            logger.warning(f"[{collection}] Bronze is empty — skipping Silver.")
            return df
        for step in silver_steps:
            df = step.run(df, collection)
        df = df.withColumn("_updated_at", sf.current_timestamp())
        DeltaSink().run(df, table=f"silver.adr_{collection}", mode="overwrite")
        logger.info(f"[{collection}] Silver: {df.count()} rows")
        return df

    def _gold(self, df: Any, collection: str) -> Any:
        gold_steps = ADR_STEPS[collection]["gold"]
        if df.isEmpty():
            logger.warning(f"[{collection}] Silver is empty — skipping Gold.")
            return df
        for step in gold_steps:
            df = step.run(df, collection)
        DeltaSink().run(df, table=f"gold.adr_{collection}", mode="overwrite")
        logger.info(f"[{collection}] Gold: {df.count()} rows")
        return df

    def _export_collection(
        self,
        df: Any,
        collection: str,
        export_profile: Optional[str] = None,
    ) -> Optional[str]:
        export_filename = EXPORT_FILENAMES.get(collection)
        if export_filename is None:
            logger.info(f"[{collection}] export skipped: no canonical export mapping")
            return None
        dest = self.resolve_export_destination(export_filename, profile=export_profile)
        JSONSink().run(df, dest, partitions=None, format="json")
        logger.info(
            f"[{collection}] exported Gold to JSON: {dest} "
            f"(profile={export_profile or config.export_profile})"
        )
        return dest

    def run(
        self,
        collections: Optional[List[str]] = None,
        user: Optional[str] = None,
        password: Optional[str] = None,
        layers: Optional[List[str]] = None,
        date: Optional[str] = None,
        export: bool = False,
        export_profile: Optional[str] = None,
        emit_metrics: bool = True,
        dependencies: bool = True,
    ) -> Dict[str, Dict[str, Any]]:
        _user = user or os.environ.get("ADR_USER", "")
        _password = password or os.environ.get("ADR_PASSWORD", "")
        _collections = collections or list(DEFAULT_ADR_COLLECTIONS)
        _layers = set(layers or ALL_LAYERS)

        results: Dict[str, Dict[str, Any]] = {}
        exported_collections: List[str] = []
        skipped_exports: List[str] = []

        if export:
            logger.info(f"[adr] collections selected: {_collections}")

        if "gold" in _layers and "encoder_sessions" in _collections:
            exercise_kwargs = {"emit_metrics": False, "dependencies": False}
            if export:
                exercise_kwargs.update({"export": True, "export_profile": export_profile})
            ExercisesFlow().run(**exercise_kwargs)

        for collection in _collections:
            bronze_path = silver_df = gold_df = None

            if "bronze" in _layers:
                bronze_path = self.task_bronze(collection, _user, _password)

            if "silver" in _layers:
                silver_df = self.task_silver(collection, date)

            if "gold" in _layers and collection not in TABLES_TO_NOT_PROMOTE:
                source = config.get_spark().table(f"silver.adr_{collection}")
                gold_df = self.task_gold(source, collection)

            if export and gold_df is not None and not gold_df.isEmpty():
                if self.task_export(gold_df, collection, export_profile) is None:
                    skipped_exports.append(collection)
                else:
                    exported_collections.append(collection)

            results[collection] = {
                "bronze": bronze_path,
                "silver": silver_df,
                "gold": gold_df,
            }
            logger.info(f"[{collection}] layers {sorted(_layers)} complete")

        if export:
            logger.info(
                f"[adr] export summary: exported={exported_collections} skipped={skipped_exports}"
            )

        self.publish_run_summary(
            title="adr run summary",
            details={
                "collections": sorted(_collections),
                "layers": sorted(_layers),
                "export": export,
                "export_profile": export_profile or config.export_profile,
            },
            emit_metrics=emit_metrics,
        )
        if dependencies:
            self._cascade(layers)
        return results

    def add_subparser(self, sub: Any) -> None:
        p = sub.add_parser(self.name, help=self.help)
        p.add_argument("--collections", nargs="+", default=None, choices=list(ADR_STEPS))
        p.add_argument(
            "--layer",
            dest="layers",
            nargs="+",
            choices=list(ALL_LAYERS),
            default=None,
            metavar="LAYER",
        )
        p.add_argument("--date", default=None)
        p.add_argument("--user", default=None)
        p.add_argument("--password", default=None)
        p.add_argument("--export", action="store_true", default=False)
        p.add_argument("--no-dependencies", dest="dependencies", action="store_false", default=True)
        p.set_defaults(func=self._run_from_args)

    def _run_from_args(self, args: argparse.Namespace) -> int:
        self.run(
            collections=args.collections,
            layers=args.layers,
            date=args.date,
            user=args.user,
            password=args.password,
            export=args.export,
            dependencies=args.dependencies,
        )
        return 0


if __name__ == "__main__":
    parser = argparse.ArgumentParser(prog="adr_etl", description="ADR medallion pipeline")
    parser.add_argument(
        "--layer",
        dest="layers",
        nargs="+",
        choices=list(ALL_LAYERS),
        default=None,
        metavar="LAYER",
    )
    parser.add_argument(
        "--collection",
        dest="collections",
        nargs="+",
        choices=list(ADR_STEPS),
        default=None,
        metavar="COLLECTION",
    )
    parser.add_argument("--date", default=None)
    parser.add_argument("--user", default=None)
    parser.add_argument("--password", default=None)
    parser.add_argument("--export", action="store_true", default=False)
    parser.add_argument("--no-dependencies", dest="dependencies", action="store_false", default=True)
    args = parser.parse_args()

    AdrFlow().run(
        collections=args.collections,
        layers=args.layers,
        date=args.date,
        user=args.user,
        password=args.password,
        export=args.export,
        dependencies=args.dependencies,
    )

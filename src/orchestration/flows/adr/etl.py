"""
ADR full ETL pipeline: Bronze → Silver → Gold.

Authenticates against the ``adr-encoder`` Firebase project, fetches every
Firestore collection listed in ``ADR_STEPS``, then promotes each through
the medallion stack.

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
from typing import Any, Callable, Dict, List, Optional

import pyspark.sql.functions as sf
from dotenv import load_dotenv
from loguru import logger

load_dotenv()

try:
    from ...core.builder import _wrap_as_task, _wrap_as_flow
    from .queries import ADR_STEPS
    from ....connectors.sources.firebase import FirebaseConnector
    from ....connectors.sinks.delta import DeltaSink
    from ....connectors.sinks.json import JSONSink
    from ....utils.config import config
    from ....utils.io import load_config
except Exception:
    from src.orchestration.core.builder import _wrap_as_task, _wrap_as_flow  # type: ignore
    from src.orchestration.flows.adr.queries import ADR_STEPS               # type: ignore
    from src.connectors.sources.firebase import FirebaseConnector            # type: ignore
    from src.connectors.sinks.delta import DeltaSink                        # type: ignore
    from src.connectors.sinks.json import JSONSink                          # type: ignore
    from src.utils.config import config                                      # type: ignore
    from src.utils.io import load_config                                     # type: ignore


ALL_LAYERS = ("bronze", "silver", "gold")

BRONZE_BATCH_SIZE = 5000


def _bronze_dir() -> str:
    return load_config("configs/config.yaml")["paths"]["bronze"]


def _entity_dir(collection: str) -> str:
    return os.path.join(_bronze_dir(), "adr", collection)


def _read_bronze(collection: str, date: Optional[str] = None):
    entity_dir = _entity_dir(collection)

    if date:
        partition = os.path.join(entity_dir, f"partition={date}")
    else:
        if not os.path.isdir(entity_dir):
            raise FileNotFoundError(f"No bronze data for '{collection}' at {entity_dir}")
        partitions = sorted(
            [d for d in os.listdir(entity_dir) if d.startswith("partition=")],
            reverse=True,
        )
        if not partitions:
            raise FileNotFoundError(f"No bronze partitions found in {entity_dir}")
        partition = os.path.join(entity_dir, partitions[0])
        logger.info(f"[{collection}] Reading latest bronze partition: {partitions[0]}")

    files = [
        os.path.join(partition, f)
        for f in os.listdir(partition)
        if f.endswith(".jsonl")
    ]
    if not files:
        raise FileNotFoundError(f"No bronze files for '{collection}' in {partition}")

    return config.get_spark().read.json(files)


# ---------------------------------------------------------------------------
# Layer functions
# ---------------------------------------------------------------------------

def _adr_bronze(collection: str, user: str, password: str) -> str:
    source_collection = ADR_STEPS[collection]["source_collection"]
    connector = FirebaseConnector(user=user, password=password, project="adr")
    records = connector.run(source_collection)

    now = datetime.now()
    records = [
        {
            **record,
            "_layer": "bronze",
            "_ingest_timestamp": now.isoformat(),
            "_source": "adr_firebase",
        }
        for record in records
    ]

    partition_date = now.strftime("%Y%m%d")
    time_suffix = now.strftime("%H%M%S")
    sink = JSONSink()
    batches = [records[i: i + BRONZE_BATCH_SIZE] for i in range(0, max(len(records), 1), BRONZE_BATCH_SIZE)]
    partition_dir = None

    for batch_index, batch in enumerate(batches):
        dest = os.path.join(
            _entity_dir(collection),
            f"{time_suffix}_part{batch_index:04d}.jsonl",
        )
        path = sink.run(batch, dest, partitions={"partition": partition_date})
        if partition_dir is None:
            partition_dir = os.path.dirname(path)

    logger.info(f"[{collection}] bronze: {len(records)} records → {len(batches)} file(s) in {partition_dir}")
    return partition_dir


def _adr_silver(collection: str, date: Optional[str] = None) -> Any:
    silver_steps = ADR_STEPS[collection]["silver"]
    df = _read_bronze(collection, date)
    if df.isEmpty():
        logger.warning(f"[{collection}] Bronze is empty — skipping Silver.")
        return df
    for step in silver_steps:
        df = step.run(df, collection)
    ts = datetime.now().isoformat()
    df = df.withColumn("_layer", sf.lit("silver")) \
           .withColumn("_validated_at", sf.lit(ts))
    DeltaSink().run(df, table=f"silver.adr_{collection}", mode="overwrite")
    logger.info(f"[{collection}] Silver: {df.count()} rows")
    return df


def _adr_gold(df, collection: str) -> Any:
    gold_steps = ADR_STEPS[collection]["gold"]
    if df.isEmpty():
        logger.warning(f"[{collection}] Silver is empty — skipping Gold.")
        return df
    for step in gold_steps:
        df = step.run(df, collection)
    ts = datetime.now().isoformat()
    df = df.withColumn("_layer", sf.lit("gold")) \
           .withColumn("_transformed_at", sf.lit(ts))
    DeltaSink().run(df, table=f"gold.adr_{collection}", mode="overwrite")
    logger.info(f"[{collection}] Gold: {df.count()} rows")
    return df


_t_bronze = _wrap_as_task(_adr_bronze, name="adr_bronze")
_t_silver = _wrap_as_task(_adr_silver, name="adr_silver")
_t_gold   = _wrap_as_task(_adr_gold,   name="adr_gold")


# ---------------------------------------------------------------------------
# Pipeline
# ---------------------------------------------------------------------------

def _adr_pipeline(
    collections: Optional[List[str]] = None,
    user: Optional[str] = None,
    password: Optional[str] = None,
    layers: Optional[List[str]] = None,
    date: Optional[str] = None,
    export: bool = False,
) -> Dict[str, Dict[str, Any]]:
    _user        = user     or os.environ.get("adr_user", "")
    _password    = password or os.environ.get("adr_password", "")
    _collections = collections or list(ADR_STEPS)
    _layers      = set(layers or ALL_LAYERS)

    results: Dict[str, Dict[str, Any]] = {}

    for collection in _collections:
        bronze_path = silver_df = gold_df = None

        if "bronze" in _layers:
            bronze_path = _t_bronze(collection, _user, _password)

        if "silver" in _layers:
            silver_df = _t_silver(collection, date)

        if "gold" in _layers:
            source = silver_df if silver_df is not None else config.get_spark().table(f"silver.adr_{collection}")
            gold_df = _t_gold(source, collection)

        if export and gold_df is not None and not gold_df.isEmpty():
            gold_path = load_config("configs/config.yaml")["paths"]["gold"]
            dest = os.path.join(gold_path, "adr", collection, f"{collection}_final")
            JSONSink().run(gold_df, dest)
            logger.info(f"[{collection}] exported Gold to JSON: {dest}")

        results[collection] = {
            "bronze": bronze_path,
            "silver": silver_df,
            "gold":   gold_df,
        }
        logger.info(f"[{collection}] layers {sorted(_layers)} complete")

    return results


_adr_pipeline.__name__ = "adr_pipeline"
_adr_pipeline.__qualname__ = "adr_pipeline"

adr_etl_flow: Callable = _wrap_as_flow(_adr_pipeline, name="adr_pipeline")


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    parser = argparse.ArgumentParser(prog="adr_etl", description="ADR medallion pipeline")
    parser.add_argument(
        "--layer", dest="layers", nargs="+", choices=list(ALL_LAYERS),
        default=None, metavar="LAYER",
        help="Layers to run (bronze silver gold). Defaults to all three.",
    )
    parser.add_argument(
        "--collection", dest="collections", nargs="+",
        choices=list(ADR_STEPS), default=None, metavar="COLLECTION",
        help="Collections to process. Defaults to all.",
    )
    parser.add_argument("--date", default=None)
    parser.add_argument("--user", default=None)
    parser.add_argument("--password", default=None)
    parser.add_argument("--export", action="store_true", default=False)
    args = parser.parse_args()

    adr_etl_flow(
        collections=args.collections,
        layers=args.layers,
        date=args.date,
        user=args.user,
        password=args.password,
        export=args.export,
    )

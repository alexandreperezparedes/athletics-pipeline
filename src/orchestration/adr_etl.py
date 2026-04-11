"""
ADR full ETL pipeline: Bronze → Silver → Gold.

Authenticates against the ``adr-encoder`` Firebase project, fetches every
Firestore collection listed in ``ADR_QUERIES``, then promotes each through
the medallion stack.

Adding a new collection requires only a new entry in ``adr_queries.ADR_QUERIES``
— no changes to this file or to validate.py / transform.py.

Credentials are read from the ``adr_user`` / ``adr_password`` environment
variables (see ``.env.example``). They can be overridden at call time.

Usage
-----
    # Full pipeline
    uv run python -m src.orchestration.adr_etl

    # Bronze only
    uv run python -m src.orchestration.adr_etl --layer bronze

    # Silver from latest bronze partition
    uv run python -m src.orchestration.adr_etl --layer silver

    # Gold from a specific bronze date
    uv run python -m src.orchestration.adr_etl --layer silver gold --date 20260101

    # Single collection
    uv run python -m src.orchestration.adr_etl --collection entrenamientos
"""
from __future__ import annotations

import argparse
import os
from datetime import datetime
from typing import Any, Callable, Dict, List, Optional

from dotenv import load_dotenv
from loguru import logger

load_dotenv()

try:
    from .builder import _wrap_as_task, _wrap_as_flow
    from .query import apply_silver_etl, apply_gold_etl
    from .adr_queries import ADR_QUERIES
    from ..connectors.sources.firebase import FirebaseConnector
    from ..connectors.sinks.delta import DeltaSink
    from ..connectors.sinks.json import JSONSink
    from ..utils.config import config
    from ..utils.io import load_config, ensure_dir
except Exception:
    from src.orchestration.builder import _wrap_as_task, _wrap_as_flow  # type: ignore
    from src.orchestration.query import apply_silver_etl, apply_gold_etl  # type: ignore
    from src.orchestration.adr_queries import ADR_QUERIES                 # type: ignore
    from src.connectors.sources.firebase import FirebaseConnector         # type: ignore
    from src.connectors.sinks.delta import DeltaSink                      # type: ignore
    from src.connectors.sinks.json import JSONSink                        # type: ignore
    from src.utils.config import config                                   # type: ignore
    from src.utils.io import load_config, ensure_dir                      # type: ignore


ALL_LAYERS = ("bronze", "silver", "gold")


def _bronze_dir() -> str:
    return load_config("configs/config.yaml")["paths"]["bronze"]


def _read_bronze(collection: str, date: Optional[str] = None):
    """
    Read bronze JSONL for *collection* from a date partition.

    Args:
        collection: Firestore collection name (e.g. 'entrenamientos').
        date:       Partition date as YYYYMMDD string. Defaults to the latest
                    partition found in the bronze directory.
    """
    base = _bronze_dir()

    if date:
        partition = os.path.join(base, f"partition={date}")
    else:
        partitions = sorted(
            [d for d in os.listdir(base) if d.startswith("partition=")],
            reverse=True,
        )
        if not partitions:
            raise FileNotFoundError(f"No bronze partitions found in {base}")
        partition = os.path.join(base, partitions[0])
        logger.info(f"Reading latest bronze partition: {partitions[0]}")

    files = [
        os.path.join(partition, f)
        for f in os.listdir(partition)
        if f.startswith(f"adr_{collection}") and f.endswith(".jsonl")
    ]
    if not files:
        raise FileNotFoundError(
            f"No bronze files for '{collection}' in {partition}"
        )

    return config.get_spark().read.json(files)


# ---------------------------------------------------------------------------
# Layer functions
# ---------------------------------------------------------------------------

def _adr_bronze(collection: str, user: str, password: str) -> str:
    """Fetch one Firestore collection → partitioned Bronze JSONL. Returns the written path."""
    connector = FirebaseConnector(user=user, password=password, project="adr")
    records = connector.run(collection)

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

    dest = os.path.join(_bronze_dir(), f"adr_{collection}_{now.strftime('%H%M%S')}.jsonl")
    path = JSONSink().run(records, dest, partitions={"partition": now.strftime("%Y%m%d")})
    return path


def _adr_silver(collection: str, date: Optional[str] = None) -> Any:
    """Read bronze JSONL → apply Silver ETL → write managed Delta table."""
    query = ADR_QUERIES[collection]
    df = _read_bronze(collection, date)
    clean_df = apply_silver_etl(df, query)
    DeltaSink().run(clean_df, table=f"silver.adr_{collection}", mode="overwrite")
    return clean_df


def _adr_gold(df, collection: str) -> Any:
    """Apply Gold ETL from *df* → managed Delta table."""
    query = ADR_QUERIES[collection]
    gold_df = apply_gold_etl(df, query)
    DeltaSink().run(gold_df, table=f"gold.adr_{collection}", mode="overwrite")
    return gold_df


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
) -> Dict[str, Dict[str, Any]]:
    """
    Run the ADR pipeline for the requested layers and collections.

    Args:
        collections: Firestore collections to process. Defaults to all in ADR_QUERIES.
        user:        Firebase email. Falls back to ``adr_user`` env var.
        password:    Firebase password. Falls back to ``adr_password`` env var.
        layers:      Layers to run — any subset of ('bronze', 'silver', 'gold').
                     Defaults to all three.
        date:        Bronze partition date (YYYYMMDD) to read when starting from
                     silver or gold without running bronze first.
    """
    _user        = user     or os.environ.get("adr_user", "")
    _password    = password or os.environ.get("adr_password", "")
    _collections = collections or list(ADR_QUERIES)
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

        results[collection] = {
            "bronze": bronze_path,
            "silver": silver_df,
            "gold":   gold_df,
        }
        logger.info(f"[{collection}] layers {sorted(_layers)} complete")

    return results


_adr_pipeline.__name__ = "adr_pipeline"
_adr_pipeline.__qualname__ = "adr_pipeline"

adr_pipeline_flow: Callable = _wrap_as_flow(_adr_pipeline, name="adr_pipeline")


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    parser = argparse.ArgumentParser(prog="adr_etl", description="ADR medallion pipeline")
    parser.add_argument(
        "--layer", dest="layers", nargs="+", choices=list(ALL_LAYERS),
        default=None,
        metavar="LAYER",
        help="Layers to run (bronze silver gold). Defaults to all three.",
    )
    parser.add_argument(
        "--collection", dest="collections", nargs="+",
        choices=list(ADR_QUERIES), default=None,
        metavar="COLLECTION",
        help="Collections to process. Defaults to all.",
    )
    parser.add_argument(
        "--date", default=None,
        help="Bronze partition date (YYYYMMDD) to read when skipping bronze.",
    )
    parser.add_argument("--user",     default=None, help="Firebase email (overrides env var)")
    parser.add_argument("--password", default=None, help="Firebase password (overrides env var)")
    args = parser.parse_args()

    adr_pipeline_flow(
        collections=args.collections,
        layers=args.layers,
        date=args.date,
        user=args.user,
        password=args.password,
    )

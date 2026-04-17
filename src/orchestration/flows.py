"""
CLI entry point for the athletics pipeline orchestration.

Flow catalog
------------
    athletics_etl   src/orchestration/flows/athletics_etl.py
    adr_etl         src/orchestration/flows/adr/etl.py

Usage
-----
    uv run python -m src.orchestration.flows run     --entity athletes
    uv run python -m src.orchestration.flows prefect --entity athletes
    uv run python -m src.orchestration.flows adr
    uv run python -m src.orchestration.flows adr --collections training_sessions progress
"""
from __future__ import annotations

import argparse
from typing import Dict, Any, Optional

try:
    from .core.builder import PREFECT_AVAILABLE, PREFECT_VERSION
    from .flows.athletics_etl import etl_flow
    from .flows.adr.etl import adr_etl_flow
    from ..etl.ingest import ingest_data
    from ..etl.validate import validate_data
    from ..etl.transform import transform_data
    from ..etl.export import export_data
    from ..connectors.sinks.delta import DeltaSink
except Exception:
    from src.orchestration.core.builder import PREFECT_AVAILABLE, PREFECT_VERSION  # type: ignore
    from src.orchestration.flows.athletics_etl import etl_flow                    # type: ignore
    from src.orchestration.flows.adr.etl import adr_etl_flow                      # type: ignore
    from src.etl.ingest import ingest_data                                         # type: ignore
    from src.etl.validate import validate_data                                     # type: ignore
    from src.etl.transform import transform_data                                   # type: ignore
    from src.etl.export import export_data                                         # type: ignore
    from src.connectors.sinks.delta import DeltaSink                               # type: ignore


def _run_pipeline(entity: str, source: Optional[str] = None, export_name: Optional[str] = None, export: bool = False) -> Dict[str, Any]:
    """Run the ETL pipeline sequentially (ingest -> validate -> transform -> export).

    Writes Silver and Gold layers as Delta named tables.
    Flat-file export (CSV/Excel/JSON) only runs when export=True.
    """
    print(f"Running pipeline for entity={entity} source={source}")

    if source is None:
        source = f"data/sample/{entity}_sample.csv"

    df_bronze = ingest_data(source, entity)

    df_silver = validate_data(df_bronze, entity)
    sink = DeltaSink()
    sink.run(df_silver, table=f"silver.{entity}")

    df_gold = transform_data(df_silver, entity)
    sink.run(df_gold, table=f"gold.{entity}")

    exported = {}
    if export:
        if export_name is None:
            export_name = f"{entity}_final"
        exported = export_data(df_gold, export_name)

    return {
        "entity": entity,
        "source": source,
        "exported": exported,
    }


def main(argv: Optional[list[str]] = None) -> int:
    parser = argparse.ArgumentParser(prog="flows")
    sub = parser.add_subparsers(dest="cmd", required=False)

    run_parser = sub.add_parser("run", help="Run pipeline directly without Prefect")
    run_parser.add_argument("--entity", default="athletes")
    run_parser.add_argument("--source", default=None)
    run_parser.add_argument("--export-name", default=None)
    run_parser.add_argument("--export", action="store_true", default=False,
                            help="Export Gold layer to CSV/Excel/JSON after writing Delta tables.")

    pref_parser = sub.add_parser("prefect", help="Run athletics_etl flow via Prefect (if installed)")
    pref_parser.add_argument("--entity", default="athletes")
    pref_parser.add_argument("--source", default=None)
    pref_parser.add_argument("--export-name", default=None)

    adr_parser = sub.add_parser("adr", help="Extract raw ADR (Firebase) data to Bronze layer")
    adr_parser.add_argument("--collections", nargs="+", default=None,
                            help="Collections to fetch (default: training_sessions progress velocity_profiles)")
    adr_parser.add_argument("--user", default=None, help="ADR user (overrides adr_user env var)")
    adr_parser.add_argument("--password", default=None, help="ADR password (overrides adr_password env var)")
    adr_parser.add_argument(
        "--export", action="store_true", default=False,
        help="Export Gold layer to JSON files after writing Delta tables.",
    )

    args = parser.parse_args(argv)

    if args.cmd == "adr":
        if not PREFECT_AVAILABLE:
            print("Prefect is not installed in this environment. Install it with: uv pip install prefect")
            return 2
        print(f"Prefect detected (version={PREFECT_VERSION}). Running ADR bronze ingest flow...")
        result = adr_etl_flow(
            collections=args.collections,
            user=args.user,
            password=args.password,
            export=args.export,
        )
        summary = {}
        for col, layers in result.items():
            summary[col] = {}
            for layer, value in layers.items():
                if value is None:
                    summary[col][layer] = "skipped"
                elif hasattr(value, "isEmpty"):
                    summary[col][layer] = "skipped" if value.isEmpty() else f"{value.count()} rows"
                else:
                    summary[col][layer] = str(value)
        print("ADR ingest complete:", summary)
        return 0

    if args.cmd == "prefect":
        if not PREFECT_AVAILABLE:
            print("Prefect is not installed in this environment. Install it with: uv pip install prefect")
            return 2
        print(f"Prefect detected (version={PREFECT_VERSION}). Running flow via Prefect...")
        source = args.source or f"data/sample/{args.entity}_sample.csv"
        export_name = args.export_name or f"{args.entity}_final"
        etl_flow(
            source=source,
            entity=args.entity,
            destination=f"data/gold/{export_name}",
        )
        return 0

    # Default: run directly (with Bronze-layer writes via ingest_data)
    print("Running pipeline directly (no Prefect orchestration)")
    result = _run_pipeline(args.entity, args.source, args.export_name, export=args.export)
    print("Pipeline result:\n", result)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

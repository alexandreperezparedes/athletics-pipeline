"""
Minimal orchestration example that ties together the ETL modules.

This file supports two modes:
- Direct run (no Prefect required): `python -m src.orchestration.flows run --entity athletes`
- Prefect run (if `prefect` is installed): `python -m src.orchestration.flows prefect --entity athletes`

The script attempts to use Prefect's `flow`/`task` decorators when available,
but will always work as a plain Python runner so you can start quickly.
"""
from __future__ import annotations

import argparse
import sys
from typing import Any, Dict, Optional

try:
    import prefect  # type: ignore
    from prefect import flow, task  # type: ignore
    PREFECT_AVAILABLE = True
    PREFECT_VERSION = getattr(prefect, "__version__", "unknown")
except Exception:
    PREFECT_AVAILABLE = False
    PREFECT_VERSION = None


# Import ETL functions (try package and module import variants to be robust when
# executed as script or as module)
try:
    # When executed as module: `python -m src.orchestration.flows`
    from ..etl.ingest import ingest_data
    from ..etl.validate import validate_data
    from ..etl.transform import transform_data
    from ..etl.export import export_data
except Exception:
    # Fallback when executed directly as a script file
    from src.etl.ingest import ingest_data  # type: ignore
    from src.etl.validate import validate_data  # type: ignore
    from src.etl.transform import transform_data  # type: ignore
    from src.etl.export import export_data  # type: ignore


def _run_pipeline(entity: str, source: Optional[str] = None, export_name: Optional[str] = None) -> Dict[str, Any]:
    """Run the ETL pipeline sequentially (ingest -> validate -> transform -> export).

    Returns a dict with metadata and exported file paths.
    """
    print(f"Running pipeline for entity={entity} source={source}")

    # 1) Ingest: if source is None, assume data/sample files exist
    if source is None:
        source = f"data/sample/{entity}_sample.csv"

    df_bronze = ingest_data(source, entity)

    # 2) Validate (promote to Silver)
    df_silver, validation_report = validate_data(df_bronze, entity)

    # 3) Transform (promote to Gold)
    df_gold = transform_data(df_silver, entity)

    # 4) Export
    if export_name is None:
        export_name = f"{entity}_final"

    exported = export_data(df_gold, export_name)

    return {
        "entity": entity,
        "source": source,
        "validation": validation_report,
        "exported": exported,
    }


if PREFECT_AVAILABLE:
    @task(name="ingest")
    def t_ingest(source: str, entity: str):
        return ingest_data(source, entity)

    @task(name="validate")
    def t_validate(df, entity: str):
        return validate_data(df, entity)

    @task(name="transform")
    def t_transform(df, entity: str):
        return transform_data(df, entity)

    @task(name="export")
    def t_export(df, name: str):
        return export_data(df, name)

    @flow(name="athletics_etl")
    def etl_flow(entity: str, source: Optional[str] = None, export_name: Optional[str] = None):
        """Prefect flow that orchestrates the ETL steps."""
        if source is None:
            source = f"data/sample/{entity}_sample.csv"

        df_bronze = t_ingest(source, entity)
        df_silver, report = t_validate(df_bronze, entity)
        df_gold = t_transform(df_silver, entity)
        exported = t_export(df_gold, export_name or f"{entity}_final")
        return {"validation": report, "exported": exported}


def main(argv: Optional[list[str]] = None) -> int:
    parser = argparse.ArgumentParser(prog="flows")
    sub = parser.add_subparsers(dest="cmd", required=False)

    run_parser = sub.add_parser("run", help="Run pipeline directly without Prefect")
    run_parser.add_argument("--entity", default="athletes")
    run_parser.add_argument("--source", default=None)
    run_parser.add_argument("--export-name", default=None)

    pref_parser = sub.add_parser("prefect", help="Run pipeline via Prefect (if installed)")
    pref_parser.add_argument("--entity", default="athletes")
    pref_parser.add_argument("--source", default=None)
    pref_parser.add_argument("--export-name", default=None)

    args = parser.parse_args(argv)

    if args.cmd == "prefect":
        if not PREFECT_AVAILABLE:
            print("Prefect is not installed in this environment. Install it with: uv pip install prefect")
            return 2
        print(f"Prefect detected (version={PREFECT_VERSION}). Running flow via Prefect...")
        # Call the Prefect flow (this will use Prefect's orchestration/runtime)
        etl_flow(args.entity, args.source, args.export_name)
        return 0

    # Default: run directly
    print("Running pipeline directly (no Prefect orchestration)")
    result = _run_pipeline(args.entity, args.source, args.export_name)
    print("Pipeline result:\n", result)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

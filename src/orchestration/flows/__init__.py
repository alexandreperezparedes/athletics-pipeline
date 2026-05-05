"""
CLI entry point for the athletics pipeline orchestration.

Flow catalog
------------
    athletes_etl       src/orchestration/flows/athletes/etl.py
    sprint_trials_etl  src/orchestration/flows/sprint_trials/etl.py
    adr_etl            src/orchestration/flows/adr/etl.py
    export_sync        src/orchestration/flows/export_sync/etl.py

Usage
-----
    uv run python -m src.orchestration.flows athletes
    uv run python -m src.orchestration.flows sprint-trials
    uv run python -m src.orchestration.flows sprint-trials --layer silver gold --date 20251117
    uv run python -m src.orchestration.flows adr
    uv run python -m src.orchestration.flows adr --collections progress
    uv run python -m src.orchestration.flows export-sync --profile real
"""
from __future__ import annotations

import argparse
from typing import List, Optional

from ..core.base_flow import BaseFlow
from .athletes.etl import AthletesFlow
from .adr.etl import AdrFlow
from .sprint_trials.etl import SprintTrialsFlow
from .export_sync.etl import ExportSyncFlow
from .rfea_ranking.etl import RfeaRankingFlow


_REGISTRY: List[BaseFlow] = [AthletesFlow(), SprintTrialsFlow(), AdrFlow(), RfeaRankingFlow(), ExportSyncFlow()]


def main(argv: Optional[list] = None) -> int:
    parser = argparse.ArgumentParser(prog="flows")
    sub = parser.add_subparsers(dest="cmd", required=True)

    for flow in _REGISTRY:
        flow.add_subparser(sub)

    args = parser.parse_args(argv)

    if hasattr(args, "func"):
        return args.func(args)

    parser.print_help()
    return 2


if __name__ == "__main__":
    raise SystemExit(main())

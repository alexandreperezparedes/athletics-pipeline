"""
CLI entry point for the athletics pipeline orchestration.

Flow catalog
------------
    athletes          src/orchestration/flows/athletes/etl.py
    sprint_trials     src/orchestration/flows/sprint_trials/etl.py
    adr               src/orchestration/flows/adr/etl.py
    rfea_ranking      src/orchestration/flows/rfea_ranking/etl.py
    chronojump        src/orchestration/flows/chronojump/etl.py
    jump-results      src/orchestration/flows/jump_results/etl.py
    jumps             src/orchestration/flows/jumps/etl.py
    export_sync       src/orchestration/flows/export_sync/etl.py

Usage
-----
    uv run python -m src.orchestration.flows athletes
    uv run python -m src.orchestration.flows sprint-trials
    uv run python -m src.orchestration.flows sprint-trials --layer silver gold --date 20251117
    uv run python -m src.orchestration.flows adr
    uv run python -m src.orchestration.flows adr --collections progress
    uv run python -m src.orchestration.flows rfea-ranking --mode season --season 2025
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
from .chronojump.etl import ChronojumpFlow
from .jump_results.etl import JumpResultsFlow
from .jumps.etl import AdrJumpsFlow, ChronojumpJumpsFlow, JumpTypesFlow, JumpsFlow
from .exercises.etl import ExercisesFlow


_REGISTRY: List[BaseFlow] = [
    AthletesFlow(),
    SprintTrialsFlow(),
    AdrFlow(),
    RfeaRankingFlow(),
    ChronojumpFlow(),
    JumpResultsFlow(),
    AdrJumpsFlow(),
    ChronojumpJumpsFlow(),
    JumpTypesFlow(),
    JumpsFlow(),
    ExercisesFlow(),
    ExportSyncFlow(),
]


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

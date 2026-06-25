"""Thin Prefect deployment entrypoints for local orchestration."""
from __future__ import annotations

from typing import Any, Dict, List, Optional

from loguru import logger as loguru_logger
from prefect import get_run_logger

from .core.builder import _wrap_as_flow
from .core.runtime import deployment_export_profile
from .flows import (
    AdrFlow,
    AthletesFlow,
    ExportSyncFlow,
    RfeaRankingFlow,
    SprintTrialsFlow,
    ChronojumpFlow,
    JumpResultsFlow,
    AdrJumpsFlow,
    ChronojumpJumpsFlow,
    JumpTypesFlow,
    JumpsFlow,
    ExercisesFlow,
)


def athletes(
    layers: Optional[List[str]] = None,
    date: Optional[str] = None,
    export: bool = False,
    export_profile: Optional[str] = None,
    emit_metrics: bool = True,
    dependencies: bool = True,
) -> Dict[str, Any]:
    return AthletesFlow().run(
        layers=layers,
        date=date,
        export=export,
        export_profile=export_profile or deployment_export_profile(),
        emit_metrics=emit_metrics,
        dependencies=dependencies,
    )


def sprint_trials(
    layers: Optional[List[str]] = None,
    date: Optional[str] = None,
    export: bool = False,
    export_profile: Optional[str] = None,
    emit_metrics: bool = True,
    dependencies: bool = True,
) -> Dict[str, Any]:
    return SprintTrialsFlow().run(
        layers=layers,
        date=date,
        export=export,
        export_profile=export_profile or deployment_export_profile(),
        emit_metrics=emit_metrics,
        dependencies=dependencies,
    )


def adr(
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
    return AdrFlow().run(
        collections=collections,
        user=user,
        password=password,
        layers=layers,
        date=date,
        export=export,
        export_profile=export_profile or deployment_export_profile(),
        emit_metrics=emit_metrics,
        dependencies=dependencies,
    )


def rfea_ranking(
    layers: Optional[List[str]] = None,
    mode: str = "full",
    seasons: Optional[List[str]] = None,
    discovery_mode: str = "ranking",
    search_terms: Optional[List[str]] = None,
    max_athletes: int = 5000,
    max_pages: int = 100,
    page_size: int = 4000,
    max_pages_per_scope: int = 25,
    include_foreign: bool = True,
    all_modes: bool = False,
    resume: bool = False,
    reuse_filters: Optional[bool] = None,
    date: Optional[str] = None,
    export: bool = False,
    export_profile: Optional[str] = None,
    emit_metrics: bool = True,
    dependencies: bool = True,
) -> Dict[str, Any]:
    return RfeaRankingFlow().run(
        layers=layers,
        mode=mode,
        seasons=seasons,
        discovery_mode=discovery_mode,
        search_terms=search_terms,
        max_athletes=max_athletes,
        max_pages=max_pages,
        page_size=page_size,
        max_pages_per_scope=max_pages_per_scope,
        include_foreign=include_foreign,
        all_modes=all_modes,
        resume=resume,
        reuse_filters=reuse_filters,
        date=date,
        export=export,
        export_profile=export_profile or deployment_export_profile(),
        emit_metrics=emit_metrics,
        dependencies=dependencies,
    )


def chronojump(
    layers: Optional[List[str]] = None,
    mode: str = "full",
    source_path: Optional[str] = None,
    source_strategy: Optional[str] = None,
    date: Optional[str] = None,
    export: bool = False,
    export_profile: Optional[str] = None,
    emit_metrics: bool = True,
    dependencies: bool = True,
) -> Dict[str, Any]:
    return ChronojumpFlow().run(
        layers=layers,
        mode=mode,
        source_path=source_path,
        source_strategy=source_strategy,
        date=date,
        export=export,
        export_profile=export_profile or deployment_export_profile(),
        emit_metrics=emit_metrics,
        dependencies=dependencies,
    )


def jump_results(
    export: bool = False,
    export_profile: Optional[str] = None,
    emit_metrics: bool = True,
) -> Dict[str, Any]:
    return JumpResultsFlow().run(
        export=export,
        export_profile=export_profile or deployment_export_profile(),
        emit_metrics=emit_metrics,
    )


def adr_jumps(
    layers: Optional[List[str]] = None,
    user: Optional[str] = None,
    password: Optional[str] = None,
    date: Optional[str] = None,
    emit_metrics: bool = True,
    dependencies: bool = False,
) -> Dict[str, Any]:
    return AdrJumpsFlow().run(
        layers=layers,
        user=user,
        password=password,
        date=date,
        emit_metrics=emit_metrics,
        dependencies=dependencies,
    )


def chronojump_jumps(
    layers: Optional[List[str]] = None,
    mode: str = "full",
    source_path: Optional[str] = None,
    source_strategy: Optional[str] = None,
    date: Optional[str] = None,
    emit_metrics: bool = True,
    dependencies: bool = False,
) -> Dict[str, Any]:
    return ChronojumpJumpsFlow().run(
        layers=layers,
        mode=mode,
        source_path=source_path,
        source_strategy=source_strategy,
        date=date,
        emit_metrics=emit_metrics,
        dependencies=dependencies,
    )


def jump_types(
    export: bool = False,
    export_profile: Optional[str] = None,
    emit_metrics: bool = True,
    dependencies: bool = False,
) -> Dict[str, Any]:
    return JumpTypesFlow().run(
        export=export,
        export_profile=export_profile or deployment_export_profile(),
        emit_metrics=emit_metrics,
        dependencies=dependencies,
    )


def jumps(
    layers: Optional[List[str]] = None,
    user: Optional[str] = None,
    password: Optional[str] = None,
    mode: str = "full",
    source_path: Optional[str] = None,
    source_strategy: Optional[str] = None,
    date: Optional[str] = None,
    export: bool = False,
    export_profile: Optional[str] = None,
    emit_metrics: bool = True,
    dependencies: bool = True,
) -> Dict[str, Any]:
    return JumpsFlow().run(
        layers=layers,
        user=user,
        password=password,
        mode=mode,
        source_path=source_path,
        source_strategy=source_strategy,
        date=date,
        export=export,
        export_profile=export_profile or deployment_export_profile(),
        emit_metrics=emit_metrics,
        dependencies=dependencies,
    )


def exercises(
    emit_metrics: bool = True,
    dependencies: bool = False,
) -> Dict[str, Any]:
    return ExercisesFlow().run(
        emit_metrics=emit_metrics,
        dependencies=dependencies,
    )


def export_sync(
    profile: Optional[str] = None,
    refresh: bool = False,
    emit_metrics: bool = True,
    dependencies: bool = True,
) -> Dict[str, Any]:
    return ExportSyncFlow().run(
        profile=profile or deployment_export_profile(),
        refresh=refresh,
        emit_metrics=emit_metrics,
        dependencies=dependencies,
    )


def schema_evolution(dry_run: bool = True) -> Dict[str, Any]:
    from .ddl import evolution as ddl_evolution

    prefect_logger = get_run_logger()

    def forward_to_prefect(message: Any) -> None:
        prefect_logger.log(message.record["level"].no, message.record["message"])

    sink_id = loguru_logger.add(forward_to_prefect, level="INFO")
    try:
        return ddl_evolution.run(dry_run=dry_run)
    finally:
        loguru_logger.remove(sink_id)


athletes = _wrap_as_flow(athletes, name="athletes")
sprint_trials = _wrap_as_flow(sprint_trials, name="sprint-trials")
adr = _wrap_as_flow(adr, name="adr")
rfea_ranking = _wrap_as_flow(rfea_ranking, name="rfea-ranking")
chronojump = _wrap_as_flow(chronojump, name="chronojump")
jump_results = _wrap_as_flow(jump_results, name="jump-results")
adr_jumps = _wrap_as_flow(adr_jumps, name="adr-jumps")
chronojump_jumps = _wrap_as_flow(chronojump_jumps, name="chronojump-jumps")
jump_types = _wrap_as_flow(jump_types, name="jump-types")
jumps = _wrap_as_flow(jumps, name="jumps")
exercises = _wrap_as_flow(exercises, name="exercises")
export_sync = _wrap_as_flow(export_sync, name="export-sync")
schema_evolution = _wrap_as_flow(schema_evolution, name="schema-evolution")

"""BaseFlow ABC: contract for all medallion ETL flows."""
from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple

from .builder import _wrap_as_task, _wrap_as_flow, PREFECT_AVAILABLE
from ...utils.config import config


ALL_LAYERS: Tuple[str, ...] = ("bronze", "silver", "gold")

EXPORT_FILENAMES = {
    "athletes": "athletes.json",
    "sprint_trials": "sprint_trials.json",
    "sprint_segments": "sprint_segments.json",
    "encoder_sessions": "adr_encoder.json",
    "exercises": "exercises.json",
    "rfea_ranking": "rfea_ranking.json",
    "jump_results": "jump_results.json",
    "jump_types": "jump_types.json",
}

CANONICAL_EXPORT_FILENAMES = frozenset(EXPORT_FILENAMES.values())


def _project_root() -> Path:
    return Path(__file__).resolve().parents[3]


class _ImmediateFuture:
    def __init__(self, result: Any) -> None:
        self._result = result

    def result(self) -> Any:
        return self._result


def _prefect_context_active() -> bool:
    if not PREFECT_AVAILABLE:
        return False
    try:
        from prefect.context import FlowRunContext, TaskRunContext  # type: ignore
    except Exception:
        return False
    return FlowRunContext.get() is not None or TaskRunContext.get() is not None


class TaskWrapper:
    def __init__(
        self,
        task: Callable,
        is_prefect: bool,
        raw_task: Optional[Callable] = None,
    ) -> None:
        self._task = task
        self._raw_task = raw_task or task
        self._is_prefect = is_prefect

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        if self._is_prefect and not _prefect_context_active():
            return self._raw_task(*args, **kwargs)
        return self._task(*args, **kwargs)

    def submit(self, *args: Any, **kwargs: Any) -> Any:
        if self._is_prefect:
            if not _prefect_context_active():
                return _ImmediateFuture(self._raw_task(*args, **kwargs))
            return self._task.submit(*args, **kwargs)
        return _ImmediateFuture(self._task(*args, **kwargs))


@dataclass
class Dependant:
    """Layer-precise downstream dependency declaration.

    When the upstream flow runs `triggered_by_layer`, the cascade invokes
    `flow_factory().run(layers=layers_to_run, dependencies=False)` after the
    upstream completes.
    """
    flow_factory: Callable[[], "BaseFlow"]
    triggered_by_layer: str
    layers_to_run: List[str]


class BaseFlow(ABC):
    name: str
    help: str = ""
    dependants: List[Dependant] = []

    def __init__(self) -> None:
        self._flow = _wrap_as_flow(self.run, name=self.name)

    def make_task(self, fn: Callable, task_name: Optional[str] = None) -> TaskWrapper:
        clean_name = fn.__name__.lstrip("_")
        name = task_name or f"{self.name}_{clean_name}"
        wrapped = _wrap_as_task(fn, name=name)
        return TaskWrapper(wrapped, is_prefect=PREFECT_AVAILABLE, raw_task=fn)

    @abstractmethod
    def run(self, **kwargs: Any) -> Any: ...

    @abstractmethod
    def add_subparser(self, sub: Any) -> None: ...

    def __call__(self, **kwargs: Any) -> Any:
        return self.run(**kwargs)

    @staticmethod
    def resolve_export_destination(export_filename: str, profile: Optional[str] = None) -> str:
        if export_filename not in CANONICAL_EXPORT_FILENAMES:
            raise ValueError(
                f"Export filename '{export_filename}' is not canonical. "
                f"Allowed filenames: {sorted(CANONICAL_EXPORT_FILENAMES)}"
            )

        active_profile = profile or config.export_profile
        base_export_dir = config.exports.get(active_profile)
        if not base_export_dir:
            raise ValueError(
                f"Export profile '{active_profile}' not found in config. "
                f"Available profiles: {list(config.exports.keys())}"
            )

        export_dir = Path(base_export_dir)
        if not export_dir.is_absolute():
            export_dir = _project_root() / export_dir

        return str(export_dir / export_filename)

    def publish_run_summary(
        self,
        *,
        title: str,
        details: Dict[str, Any],
        emit_metrics: bool = True,
    ) -> None:
        if not emit_metrics:
            return
        from .runtime import publish_markdown_artifact

        lines = [f"# {title}", ""]
        for key, value in details.items():
            lines.append(f"- **{key}:** `{value}`")
        publish_markdown_artifact(
            key=f"{self.name.replace('_', '-')}-run-summary",
            markdown="\n".join(lines),
            description=f"{self.name} run summary",
        )

    def _cascade(self, layers: Optional[List[str]]) -> None:
        if not self.dependants:
            return
        executed = set(layers) if layers else set(ALL_LAYERS)
        for dependant in self.dependants:
            if dependant.triggered_by_layer in executed:
                dependant.flow_factory().run(
                    layers=list(dependant.layers_to_run),
                    dependencies=False,
                )

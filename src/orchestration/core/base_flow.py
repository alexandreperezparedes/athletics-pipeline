"""BaseFlow ABC: contract for all medallion ETL flows."""
from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import Any, Callable, List, Optional, Tuple

try:
    from .builder import _wrap_as_task, _wrap_as_flow, PREFECT_AVAILABLE
except Exception:
    from src.orchestration.core.builder import (  # type: ignore
        _wrap_as_task, _wrap_as_flow, PREFECT_AVAILABLE,
    )


ALL_LAYERS: Tuple[str, ...] = ("bronze", "silver", "gold")


class _ImmediateFuture:
    def __init__(self, result: Any) -> None:
        self._result = result

    def result(self) -> Any:
        return self._result


class TaskWrapper:
    def __init__(self, task: Callable, is_prefect: bool) -> None:
        self._task = task
        self._is_prefect = is_prefect

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        return self._task(*args, **kwargs)

    def submit(self, *args: Any, **kwargs: Any) -> Any:
        if self._is_prefect:
            return self._task.submit(*args, **kwargs)
        return _ImmediateFuture(self._task(*args, **kwargs))


@dataclass
class Dependant:
    """Layer-precise downstream dependency declaration.

    When the upstream flow runs `triggered_by_layer`, the runner invokes
    `flow_factory().__call__(layers=layers_to_run)` after the upstream
    completes.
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
        return TaskWrapper(wrapped, is_prefect=PREFECT_AVAILABLE)

    @abstractmethod
    def run(self, **kwargs: Any) -> Any: ...

    @abstractmethod
    def add_subparser(self, sub: Any) -> None: ...

    def __call__(self, **kwargs: Any) -> Any:
        result = self._flow(**kwargs)
        self._cascade(kwargs.get("layers"))
        return result

    def _cascade(self, layers: Optional[List[str]]) -> None:
        if not self.dependants:
            return
        executed = set(layers) if layers else set(ALL_LAYERS)
        for dependant in self.dependants:
            if dependant.triggered_by_layer in executed:
                dependant.flow_factory()(layers=list(dependant.layers_to_run))

"""
Flow builder: Prefect-conditional wrappers and the generic ``build_flow`` factory.

This module contains only infrastructure — no project-specific flow instances.
Import ``build_flow``, ``_wrap_as_task``, or ``_wrap_as_flow`` from here to
define new flows in ``flows/``.
"""
from __future__ import annotations

from typing import Any, Callable, Dict, List, Optional

try:
    import prefect  # type: ignore
    from prefect import flow, task  # type: ignore
    from prefect.cache_policies import NO_CACHE  # type: ignore
    PREFECT_AVAILABLE = True
    PREFECT_VERSION = getattr(prefect, "__version__", "unknown")
except Exception:
    PREFECT_AVAILABLE = False
    PREFECT_VERSION = None
    NO_CACHE = None

try:
    from ...connectors import SourceConnector, SinkConnector
except Exception:
    from src.connectors import SourceConnector, SinkConnector  # type: ignore


def _wrap_as_task(fn: Callable, *, name: Optional[str] = None) -> Callable:
    """Return *fn* wrapped as a Prefect @task when Prefect is available, else return *fn* unchanged."""
    if not PREFECT_AVAILABLE:
        return fn
    return task(fn, name=name or fn.__name__, cache_policy=NO_CACHE)


def _wrap_as_flow(fn: Callable, *, name: Optional[str] = None) -> Callable:
    """Return *fn* wrapped as a Prefect @flow when Prefect is available, else return *fn* unchanged."""
    if not PREFECT_AVAILABLE:
        return fn
    return flow(fn, name=name or fn.__name__)


def build_flow(
    name: str,
    connector: SourceConnector,
    sink: SinkConnector,
    steps: Optional[List] = None,
    export: Optional[SinkConnector] = None,
) -> Callable:
    """
    Build an ETL flow from a connector, Step instances, and a sink.

    Parameters
    ----------
    name : str
        Unique name for the flow (shown in the Prefect UI).
    connector : SourceConnector
        Data source. ``connector.run(source, **kwargs)`` is the first stage.
    sink : SinkConnector
        Mandatory output sink. ``sink.run(df, destination)`` returns the path.
    steps : list of Step instances, optional
        Ordered transformation steps. Each must implement ``run(df, entity) -> DataFrame``.
    export : SinkConnector, optional
        A second sink for Gold-layer export.

    Returns
    -------
    Callable
        Flow with signature::

            flow(source, entity, destination, export_destination=None, **kwargs)
            -> Dict[str, Any]

        Keys: ``"df"``, ``"sink_output"``, ``"export_output"``.
    """
    def _read(source: str, **kwargs: Any):
        return connector.run(source, **kwargs)
    _read.__name__ = f"{name}_read"

    _t_read = _wrap_as_task(_read, name=f"{name}_read")

    def _make_step_task(step) -> Callable:
        def _step(df, entity: str):
            return step.run(df, entity)
        _step.__name__ = getattr(type(step), "__name__", "step")
        _step.__qualname__ = _step.__name__
        return _wrap_as_task(_step, name=f"{name}_{_step.__name__}")

    step_tasks = [_make_step_task(step) for step in (steps or [])]

    def _sink_run(df, destination: str) -> str:
        return sink.run(df, destination)
    _sink_run.__name__ = f"{name}_sink"

    _t_sink = _wrap_as_task(_sink_run, name=f"{name}_sink")

    _t_export: Optional[Callable] = None
    if export is not None:
        def _export_run(df, destination: str) -> str:
            return export.run(df, destination)
        _export_run.__name__ = f"{name}_export"
        _t_export = _wrap_as_task(_export_run, name=f"{name}_export")

    def _flow(
        source: str,
        entity: str,
        destination: str,
        export_destination: Optional[str] = None,
        **kwargs: Any,
    ) -> Dict[str, Any]:
        df = _t_read(source, **kwargs)
        for step_task in step_tasks:
            df = step_task(df, entity)
        sink_output: str = _t_sink(df, destination)
        export_output: Optional[str] = None
        if _t_export is not None and export_destination is not None:
            export_output = _t_export(df, export_destination)
        return {"df": df, "sink_output": sink_output, "export_output": export_output}

    _flow.__name__ = name
    _flow.__qualname__ = name

    return _wrap_as_flow(_flow, name=name)

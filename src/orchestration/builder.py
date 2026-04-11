"""
Flow builder: Prefect-conditional wrappers and the generic ``build_flow`` factory.

This module contains only infrastructure — no project-specific flow instances.
Import ``build_flow``, ``_wrap_as_task``, or ``_wrap_as_flow`` from here to
define new flows in ``flows.py``.

Example
-------
>>> from src.orchestration.builder import build_flow
>>> from src.connectors import get_connector, get_sink
>>> from src.etl.validate import validate_data
>>> from src.etl.transform import transform_data
>>>
>>> my_flow = build_flow(
...     name="my_etl",
...     connector=get_connector("csv"),
...     sink=get_sink("csv"),
...     steps=[validate_data, transform_data],
... )
>>> result = my_flow(
...     source="data/sample/athletes_sample.csv",
...     entity="athletes",
...     destination="data/gold/athletes_final",
... )
"""
from __future__ import annotations

from typing import Any, Callable, Dict, List, Optional

try:
    import prefect  # type: ignore
    from prefect import flow, task  # type: ignore
    PREFECT_AVAILABLE = True
    PREFECT_VERSION = getattr(prefect, "__version__", "unknown")
except Exception:
    PREFECT_AVAILABLE = False
    PREFECT_VERSION = None

try:
    from ..connectors import SourceConnector, SinkConnector
    from ..etl.transform import transform_data
except Exception:
    from src.connectors import SourceConnector, SinkConnector  # type: ignore
    from src.etl.transform import transform_data  # type: ignore


def _wrap_as_task(fn: Callable, *, name: Optional[str] = None) -> Callable:
    """Return *fn* wrapped as a Prefect @task when Prefect is available, else return *fn* unchanged."""
    if not PREFECT_AVAILABLE:
        return fn
    return task(fn, name=name or fn.__name__)


def _wrap_as_flow(fn: Callable, *, name: Optional[str] = None) -> Callable:
    """Return *fn* wrapped as a Prefect @flow when Prefect is available, else return *fn* unchanged."""
    if not PREFECT_AVAILABLE:
        return fn
    return flow(fn, name=name or fn.__name__)


def build_flow(
    name: str,
    connector: SourceConnector,
    sink: SinkConnector,
    steps: Optional[List[Callable]] = None,
    export: Optional[SinkConnector] = None,
) -> Callable:
    """
    Build an ETL flow from reusable connector and step components.

    All stage wrappers are created once at factory call time — none are
    defined inside the flow body. When Prefect is installed, each stage
    runs as a tracked Prefect task and the returned callable is a Prefect
    @flow; otherwise it is a plain Python function. Behaviour is identical
    in both cases.

    Parameters
    ----------
    name : str
        Unique name for the flow (shown in the Prefect UI; used as prefix
        for generated task names).
    connector : SourceConnector
        Data source. ``connector.run(source, **kwargs)`` is the first stage.
    sink : SinkConnector
        Mandatory output sink. ``sink.run(df, destination)`` returns the
        resolved path string.
    steps : list of callables, optional
        Ordered transformation steps. Each must accept ``(df, entity)`` and
        return either a ``DataFrame`` or a ``(DataFrame, dict)`` tuple. Tuples
        are automatically unwrapped so only the DataFrame is forwarded.
    export : SinkConnector, optional
        A second sink for Gold-layer export. Raises ``ValueError`` at build
        time when *export* is provided but ``transform_data`` is not in
        *steps* (export is only meaningful after transformation).

    Returns
    -------
    Callable
        A flow with signature::

            flow(
                source: str,
                entity: str,
                destination: str,
                export_destination: Optional[str] = None,
                **kwargs,
            ) -> Dict[str, Any]

        Return value keys:

        - ``"df"`` — final DataFrame after all steps
        - ``"sink_output"`` — path string returned by ``sink.run()``
        - ``"export_output"`` — path string from ``export.run()``, or ``None``

    Raises
    ------
    ValueError
        At build time if *export* is not ``None`` and ``transform_data`` is
        not in *steps*.
    """
    if export is not None and transform_data not in (steps or []):
        raise ValueError(
            "'export' sink requires transform_data to be in steps "
            "(export is only applicable on Gold layer output)."
        )

    # --- Pre-build all task wrappers at factory call time ---

    def _read(source: str, **kwargs: Any):
        return connector.run(source, **kwargs)
    _read.__name__ = f"{name}_read"

    _t_read = _wrap_as_task(_read, name=f"{name}_read")

    def _make_step_task(fn: Callable) -> Callable:
        def _step(df, entity: str):
            return fn(df, entity)
        _step.__name__ = fn.__name__
        _step.__qualname__ = fn.__qualname__
        return _wrap_as_task(_step, name=f"{name}_{fn.__name__}")

    step_tasks = [_make_step_task(fn) for fn in (steps or [])]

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

    # --- Inner flow function (no Prefect references) ---

    def _flow(
        source: str,
        entity: str,
        destination: str,
        export_destination: Optional[str] = None,
        **kwargs: Any,
    ) -> Dict[str, Any]:
        df = _t_read(source, **kwargs)
        for t in step_tasks:
            result = t(df, entity)
            df = result[0] if isinstance(result, tuple) else result
        sink_output: str = _t_sink(df, destination)
        export_output: Optional[str] = None
        if _t_export is not None and export_destination is not None:
            export_output = _t_export(df, export_destination)
        return {"df": df, "sink_output": sink_output, "export_output": export_output}

    _flow.__name__ = name
    _flow.__qualname__ = name

    return _wrap_as_flow(_flow, name=name)

"""Prefect-conditional task/flow wrappers.

This module contains only infrastructure — no project-specific flow
instances. Import ``_wrap_as_task`` or ``_wrap_as_flow`` from here to
build flows in ``flows/``.
"""
from __future__ import annotations

from typing import Callable, Optional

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

"""Runtime helpers for local Prefect deployments."""
from __future__ import annotations

import os
from typing import Optional

from .builder import PREFECT_AVAILABLE


def deployment_env() -> str:
    return os.environ.get("ATHLETICS_ENV", "local").strip() or "local"


def work_pool_name() -> str:
    return (
        os.environ.get("ATHLETICS_WORK_POOL", "athletics-local").strip()
        or "athletics-local"
    )


def deployment_export_profile() -> str:
    return os.environ.get("ATHLETICS_EXPORT_PROFILE", "real").strip() or "real"


def publish_markdown_artifact(
    key: str, markdown: str, description: Optional[str] = None
) -> None:
    if not PREFECT_AVAILABLE:
        return
    try:
        from prefect.context import FlowRunContext, TaskRunContext  # type: ignore
        from prefect.artifacts import create_markdown_artifact  # type: ignore
    except Exception:
        return
    if FlowRunContext.get() is None and TaskRunContext.get() is None:
        return
    create_markdown_artifact(
        key=key,
        markdown=markdown,
        description=description,
    )

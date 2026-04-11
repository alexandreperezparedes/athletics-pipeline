"""
Standard athletics ETL flow (Bronze-free path): CSV → validate → transform → Gold.
"""
from __future__ import annotations

from typing import Callable

try:
    from .builder import build_flow
    from ..connectors import get_connector, get_sink
    from ..etl.validate import validate_data
    from ..etl.transform import transform_data
except Exception:
    from src.orchestration.builder import build_flow  # type: ignore
    from src.connectors import get_connector, get_sink  # type: ignore
    from src.etl.validate import validate_data  # type: ignore
    from src.etl.transform import transform_data  # type: ignore


etl_flow: Callable = build_flow(
    name="athletics_etl",
    connector=get_connector("csv"),
    sink=get_sink("csv"),
    steps=[validate_data, transform_data],
)
"""
Reads from CSV, validates, transforms, and writes Gold-layer output.
Use the CLI ``run`` subcommand if you need the full Bronze-layer write
provided by ``ingest_data``.
"""

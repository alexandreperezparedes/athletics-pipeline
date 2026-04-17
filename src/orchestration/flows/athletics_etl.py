"""
Standard athletics ETL flow (Bronze-free path): CSV → validate → transform → Gold.
"""
from __future__ import annotations

from typing import Callable

try:
    from ..core.builder import build_flow
    from ...connectors import get_connector, get_sink
    from ...etl.validate import DataValidator
    from ...etl.transform import DataTransformer
except Exception:
    from src.orchestration.core.builder import build_flow  # type: ignore
    from src.connectors import get_connector, get_sink     # type: ignore
    from src.etl.validate import DataValidator             # type: ignore
    from src.etl.transform import DataTransformer          # type: ignore


etl_flow: Callable = build_flow(
    name="athletics_etl",
    connector=get_connector("csv"),
    sink=get_sink("csv"),
    steps=[DataValidator(), DataTransformer()],
)
"""
Reads from CSV, validates, transforms, and writes Gold-layer output.
Use the CLI ``run`` subcommand for the full Bronze-layer write via ingest_data.
"""

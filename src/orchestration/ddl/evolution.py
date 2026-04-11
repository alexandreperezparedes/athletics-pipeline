"""
Schema evolution — add columns to existing tables, never drop.

Add an entry to CHANGES and run:
    uv run python -m src.orchestration.ddl --evolution
"""
from loguru import logger

try:
    from ..utils.config import config
except ImportError:
    from src.utils.config import config  # type: ignore

spark = config.get_spark()

CHANGES = [
    # ("silver.adr_perfiles", "ADD COLUMN coach STRING COMMENT 'Assigned coach name'"),
    # ("gold.adr_progresos",  "ADD COLUMN pb_date DATE  COMMENT 'Date the personal best was set'"),
]

for table, action in CHANGES:
    spark.sql(f"ALTER TABLE {table} {action}")
    logger.info(f"Evolved {table}: {action}")

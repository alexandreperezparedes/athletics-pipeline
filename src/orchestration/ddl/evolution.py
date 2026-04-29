"""
Schema evolution — add columns to existing tables, never drop.

Add an entry to CHANGES and run:
    uv run python -m src.orchestration.ddl --evolution
"""
from loguru import logger

from ...utils.config import config

spark = config.get_spark()

CHANGES = [
    (
        "bronze.raw_ingestion_log",
        "SET TBLPROPERTIES ("
        "'delta.columnMapping.mode' = 'name',"
        "'delta.minReaderVersion' = '2',"
        "'delta.minWriterVersion' = '5'"
        ")",
    ),
    ("bronze.raw_ingestion_log", "RENAME COLUMN row_count TO byte_size"),
]

for table, action in CHANGES:
    spark.sql(f"ALTER TABLE {table} {action}")
    logger.info(f"Evolved {table}: {action}")

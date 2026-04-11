"""
Reset: drop all tables in silver and gold, keep the databases.

    python -m src.orchestration.ddl --reset
"""
from loguru import logger

try:
    from ..utils.config import config
except ImportError:
    from src.utils.config import config  # type: ignore

spark = config.get_spark()

for database in ("silver", "gold"):
    if not spark.catalog.databaseExists(database):
        logger.info(f"Database '{database}' does not exist, skipping.")
        continue
    for table in spark.catalog.listTables(database):
        spark.sql(f"DROP TABLE IF EXISTS {database}.{table.name}")
        logger.info(f"Dropped: {database}.{table.name}")

logger.info("Reset complete — databases intact, all tables dropped.")

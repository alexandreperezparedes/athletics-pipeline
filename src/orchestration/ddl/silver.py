"""DDL: bootstrap silver database + tables from tables.py."""
from pathlib import Path
from loguru import logger

from ...utils.config import config
from .tables import SILVER_TABLES

_PROJECT_ROOT = Path(__file__).resolve().parents[3]
_WAREHOUSE = (_PROJECT_ROOT / "data" / "warehouse").as_posix()

spark = config.get_spark()
spark.sql("CREATE DATABASE IF NOT EXISTS silver")

for full_name, columns in SILVER_TABLES.items():
    schema, table_name = full_name.split(".", 1)
    path = f"{_WAREHOUSE}/{schema}/{table_name}"
    spark.sql(
        f"CREATE TABLE IF NOT EXISTS {full_name} ({columns}) "
        f"USING DELTA LOCATION '{path}'"
    )
    logger.info(f"Table ready: {full_name}")

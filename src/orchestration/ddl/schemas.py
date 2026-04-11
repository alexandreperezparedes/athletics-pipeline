"""DDL: database/schema definitions for the medallion pipeline."""
from loguru import logger

try:
    from ..utils.config import config
except ImportError:
    from src.utils.config import config  # type: ignore

spark = config.get_spark()

# ── Silver ────────────────────────────────────────────────────────────────────

spark.sql("CREATE DATABASE IF NOT EXISTS silver")
logger.info("Schema ready: silver")

# ── Gold ──────────────────────────────────────────────────────────────────────

spark.sql("CREATE DATABASE IF NOT EXISTS gold")
logger.info("Schema ready: gold")

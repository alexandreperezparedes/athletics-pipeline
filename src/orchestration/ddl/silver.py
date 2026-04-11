"""DDL: Silver database."""
from loguru import logger

try:
    from ..utils.config import config
except ImportError:
    from src.utils.config import config  # type: ignore

spark = config.get_spark()

spark.sql("CREATE DATABASE IF NOT EXISTS silver")
logger.info("Database ready: silver")

"""DDL: Silver database."""
from loguru import logger

from ...utils.config import config

spark = config.get_spark()

spark.sql("CREATE DATABASE IF NOT EXISTS silver")
logger.info("Database ready: silver")

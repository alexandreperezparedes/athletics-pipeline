"""DDL: Gold database."""
from loguru import logger

from ...utils.config import config

spark = config.get_spark()

spark.sql("CREATE DATABASE IF NOT EXISTS gold")
logger.info("Database ready: gold")

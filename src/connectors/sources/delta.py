from datetime import datetime

import pyspark.sql.functions as sf
from pyspark.sql import DataFrame
from loguru import logger
from .base import SourceConnector
from ...utils.config import config


class DeltaConnector(SourceConnector):
    """
    Source connector that reads an existing Delta Lake table into a Spark DataFrame.

    Requires delta-spark>=3.2.0 and a SparkSession configured with Delta extensions
    (handled automatically by AppConfig.get_spark()).

    Usage:
        connector = DeltaConnector()
        df = connector.run("data/gold/athletes_delta")
    """

    def run(self, source: str, **kwargs) -> DataFrame:
        """
        Load a Delta table from *source* and return a Spark DataFrame.

        Args:
            source: Path to the Delta table directory.
            **kwargs: Extra options forwarded to the Delta reader
                      (e.g. versionAsOf=2, timestampAsOf="2024-01-01").

        Returns:
            Spark DataFrame with an added ``_ingest_timestamp`` metadata column.
        """
        spark = config.get_spark()
        reader = spark.read.format("delta")
        for key, value in kwargs.items():
            reader = reader.option(key, value)

        df = reader.load(source)
        df = df.withColumn("_ingest_timestamp", sf.lit(datetime.now().isoformat()))
        logger.info(f"Read Delta table from: {source}")
        return df

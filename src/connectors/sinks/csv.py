from pyspark.sql import DataFrame
from loguru import logger
from .base import SinkConnector


class CSVSink(SinkConnector):
    """Writes a Spark DataFrame to a CSV file."""

    def run(self, df: DataFrame, destination: str, **kwargs) -> str:
        path = destination if destination.endswith(".csv") else destination + ".csv"
        df.toPandas().to_csv(path, index=False, **kwargs)
        logger.info(f"CSVSink wrote {df.count()} records to {path}")
        return path

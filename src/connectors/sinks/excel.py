from pyspark.sql import DataFrame
from loguru import logger
from .base import SinkConnector


class ExcelSink(SinkConnector):
    """Writes a Spark DataFrame to an Excel file."""

    def run(self, df: DataFrame, destination: str, **kwargs) -> str:
        path = destination if destination.endswith(".xlsx") else destination + ".xlsx"
        df.toPandas().to_excel(path, index=False, **kwargs)
        logger.info(f"ExcelSink wrote {df.count()} records to {path}")
        return path

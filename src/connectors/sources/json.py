from datetime import datetime
from typing import Optional
from pyspark.sql import DataFrame
import pyspark.sql.functions as sf
from .base import SourceConnector
from ...utils.config import config


class JsonConnector(SourceConnector):
    """JSON/JSONL source connector. Spark reads both formats identically.

    Reads all partitions per ``mode``; adds ``_ingest_timestamp``.
    """

    def run(
        self,
        source: str,
        date: Optional[str] = None,
        mode: str = "latest",
        **kwargs,
    ) -> DataFrame:
        partition_dirs = self._get_partition_dirs(source, date, mode)
        df = config.get_spark().read.json(partition_dirs)
        return df.withColumn("_ingest_timestamp", sf.lit(datetime.now().isoformat()))

import os
from datetime import datetime
from typing import Optional
from pyspark.sql import DataFrame
import pyspark.sql.functions as sf
from .base import SourceConnector
from ...utils.config import config


class CSVConnector(SourceConnector):
    """CSV source connector.

    Single file path: adds ``_source_file`` and ``_ingest_timestamp``.
    Directory path: reads all partitions per ``mode``, per-file union for
    schema compatibility; adds ``_ingest_timestamp``.
    """

    def run(
        self,
        source: str,
        date: Optional[str] = None,
        mode: str = "latest",
        **kwargs,
    ) -> DataFrame:
        ts = datetime.now().isoformat()

        if os.path.isfile(source):
            sep = kwargs.get('sep', ',')
            header = kwargs.get('header', True)
            infer_schema = kwargs.get('inferSchema', True)
            df = (
                config.get_spark().read
                .option('header', str(header).lower())
                .option('inferSchema', str(infer_schema).lower())
                .option('sep', sep)
                .csv(source)
            )
            return (
                df.withColumn('_source_file', sf.lit(os.path.basename(source)))
                  .withColumn('_ingest_timestamp', sf.lit(ts))
            )

        partition_dirs = self._get_partition_dirs(source, date, mode)
        spark = config.get_spark()
        sep = kwargs.get("sep", ",")
        read_opts = (
            spark.read
            .option("header", "true")
            .option("sep", sep)
            .option("ignoreLeadingWhiteSpace", "true")
            .option("ignoreTrailingWhiteSpace", "true")
        )
        files = [
            os.path.join(partition_dir, f)
            for partition_dir in partition_dirs
            for f in os.listdir(partition_dir)
            if f.endswith(".csv") and not f.startswith(".")
        ]
        if not files:
            raise FileNotFoundError(f"No CSV files in partition(s): {partition_dirs}")
        dfs = []
        for file_path in files:
            file_df = read_opts.csv(file_path)
            file_df = file_df.toDF(*[c.strip() for c in file_df.columns])
            partition = os.path.basename(os.path.dirname(file_path)).removeprefix(
                "partition="
            )
            file_df = (
                file_df.withColumn("_source_file", sf.lit(os.path.basename(file_path)))
                .withColumn("partition", sf.lit(partition))
            )
            dfs.append(file_df)
        result = dfs[0]
        for other in dfs[1:]:
            result = result.unionByName(other, allowMissingColumns=True)
        return result.withColumn("_ingest_timestamp", sf.lit(ts))

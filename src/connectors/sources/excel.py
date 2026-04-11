from datetime import datetime
from typing import Any
from pathlib import Path
import pandas as pd
from pyspark.sql import DataFrame
import pyspark.sql.functions as sf
from .base import SourceConnector
from ...utils.config import config


class ExcelConnector(SourceConnector):
    """
    Connector for Excel files.

    Reads a sheet and returns a Spark DataFrame with simple metadata attached.
    Excel files are read via pandas first, then converted to Spark.
    """

    def run(self, source: str, sheet_name: Any = 0, **kwargs) -> DataFrame:
        spark = config.get_spark()

        df_pandas = pd.read_excel(source, sheet_name=sheet_name, **kwargs)
        df = spark.createDataFrame(df_pandas)

        df = df.withColumn('_source_file', sf.lit(Path(source).name)) \
               .withColumn('_sheet_name', sf.lit(str(sheet_name))) \
               .withColumn('_ingest_timestamp', sf.lit(datetime.now().isoformat()))
        return df

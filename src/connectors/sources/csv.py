import os
from datetime import datetime
from pyspark.sql import DataFrame
import pyspark.sql.functions as sf
from .base import SourceConnector
from ...utils.config import config


class CSVConnector(SourceConnector):
    """Simple CSV connector that reads a CSV file and returns a Spark DataFrame.

    Adds lightweight ingest metadata (source filename and timestamp).
    """

    def run(self, source: str, **kwargs) -> DataFrame:
        spark = config.get_spark()
        sep = kwargs.get('sep', ',')
        header = kwargs.get('header', True)
        infer_schema = kwargs.get('inferSchema', True)

        df = spark.read.option('header', str(header).lower()) \
                      .option('inferSchema', str(infer_schema).lower()) \
                      .option('sep', sep) \
                      .csv(source)

        df = df.withColumn('_source_file', sf.lit(os.path.basename(source))) \
               .withColumn('_ingest_timestamp', sf.lit(datetime.now().isoformat()))
        return df

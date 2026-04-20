from pathlib import Path
from typing import List, Optional, Union
from pyspark.sql import DataFrame
from loguru import logger
from .base import SinkConnector

_WAREHOUSE_DIR = (Path(__file__).resolve().parents[4] / "data" / "warehouse").as_posix()


class DeltaSink(SinkConnector):
    """Writes a Spark DataFrame as a Delta Lake table.

    Supports two modes:
    - Named table: pass ``table="schema.table_name"`` — written to the warehouse path.
    - Path: pass ``destination="/some/path"`` — written directly to that path.
    """

    def run(
        self,
        df: DataFrame,
        destination: Optional[str] = None,
        mode: str = "overwrite",
        partition_by: Optional[Union[str, List[str]]] = None,
        table: Optional[str] = None,
        **kwargs,
    ) -> str:
        if not destination and not table:
            raise ValueError("Provide either 'destination' (path) or 'table' (schema.name)")

        cols = [partition_by] if isinstance(partition_by, str) else list(partition_by or [])

        if table:
            schema, table_name = table.rsplit(".", 1) if "." in table else ("default", table)
            path = f"{_WAREHOUSE_DIR}/{schema}/{table_name}"
            writer = df.write.format("delta").mode(mode)
            if mode == "overwrite":
                writer = writer.option("overwriteSchema", "true")
            if cols:
                writer = writer.partitionBy(cols)
            writer.save(path)
            spark = df.sparkSession
            spark.sql(f"CREATE DATABASE IF NOT EXISTS {schema}")
            spark.sql(
                f"CREATE TABLE IF NOT EXISTS {table} USING DELTA LOCATION '{path}'"
            )
            logger.info(f"DeltaSink wrote {df.count()} records to table {table} ({path})")
            return table

        writer = df.write.format("delta").mode(mode)
        if cols:
            writer = writer.partitionBy(cols)
        writer.save(destination)
        logger.info(f"DeltaSink wrote {df.count()} records to {destination}")
        return destination

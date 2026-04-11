from typing import List, Optional, Union
from pyspark.sql import DataFrame
from loguru import logger
from .base import SinkConnector


class DeltaSink(SinkConnector):
    """Writes a Spark DataFrame as a Delta Lake table.

    Supports two modes:
    - Managed table: pass ``table="schema.table_name"`` — Spark owns the path.
    - External table: pass ``destination="/some/path"`` — caller owns the path.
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
            writer = df.write.format("delta").mode(mode)
            if cols:
                writer = writer.partitionBy(cols)
            writer.saveAsTable(table)
            logger.info(f"DeltaSink wrote {df.count()} records to managed table {table}")
            return table

        writer = df.write.format("delta").mode(mode)
        if cols:
            writer = writer.partitionBy(cols)
        writer.save(destination)
        logger.info(f"DeltaSink wrote {df.count()} records to {destination}")
        return destination

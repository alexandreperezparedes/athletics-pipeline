import json
import os
from datetime import datetime
from typing import Any, Dict, List

from loguru import logger
from pyspark.sql import DataFrame

from .base import SinkConnector, _DEFAULT_PARTITIONS


class JSONSink(SinkConnector):
    """Writes data to a JSON lines file.

    Accepts either a Spark DataFrame or a list of dicts. Applies Hive-style
    path partitioning by default (today's date); pass ``partitions=None`` to
    write flat.
    """

    def run(self, data: Any, destination: str, partitions=_DEFAULT_PARTITIONS, **kwargs) -> str:
        if partitions is _DEFAULT_PARTITIONS:
            partitions = {"date": datetime.now().strftime("%Y%m%d")}

        path = self._resolve_path(destination, partitions)
        if not (path.endswith(".json") or path.endswith(".jsonl")):
            path = path + ".json"

        dir_part = os.path.dirname(path)
        if dir_part:
            os.makedirs(dir_part, exist_ok=True)

        if isinstance(data, list):
            with open(path, "w", encoding="utf-8") as f:
                for record in data:
                    f.write(json.dumps(record, ensure_ascii=False) + "\n")
            logger.info(f"JSONSink wrote {len(data)} records to {path}")
        else:
            orient = kwargs.pop("orient", "records")
            lines = kwargs.pop("lines", True)
            pandas_df = data.toPandas()
            pandas_df.to_json(path, orient=orient, lines=lines, **kwargs)
            logger.info(f"JSONSink wrote {len(pandas_df)} records to {path}")

        return path

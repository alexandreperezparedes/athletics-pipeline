from typing import Protocol
from pyspark.sql import DataFrame


class Step(Protocol):
    def run(self, df: DataFrame, entity: str) -> DataFrame: ...

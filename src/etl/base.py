from abc import ABC, abstractmethod
from pyspark.sql import DataFrame


class Step(ABC):
    @abstractmethod
    def run(self, df: DataFrame, entity: str) -> DataFrame: ...

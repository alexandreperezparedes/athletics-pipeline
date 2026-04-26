from __future__ import annotations

from dataclasses import dataclass, field
from typing import List, Optional

import pyspark.sql.functions as sf
from pyspark.sql import DataFrame

from .base import Step
from pyspark.sql.types import (
    ArrayType, BinaryType, BooleanType, ByteType, DateType,
    DoubleType, FloatType, IntegerType, LongType, ShortType,
    StringType, TimestampType,
)


# ---------------------------------------------------------------------------
# Type helpers
# ---------------------------------------------------------------------------

_DTYPE_MAP = {
    "boolean":   BooleanType(),
    "bool":      BooleanType(),
    "byte":      ByteType(),
    "tinyint":   ByteType(),
    "short":     ShortType(),
    "smallint":  ShortType(),
    "integer":   IntegerType(),
    "int":       IntegerType(),
    "long":      LongType(),
    "bigint":    LongType(),
    "float":     FloatType(),
    "double":    DoubleType(),
    "string":    StringType(),
    "str":       StringType(),
    "binary":    BinaryType(),
    "date":      DateType(),
    "timestamp": TimestampType(),
}


def _spark_type(name: str):
    dtype = _DTYPE_MAP.get(name.lower())
    if dtype is None:
        raise ValueError(f"Unknown dtype '{name}'. Supported: {list(_DTYPE_MAP)}")
    return dtype


# ---------------------------------------------------------------------------
# Spec dataclasses
# ---------------------------------------------------------------------------

@dataclass
class CastSpec:
    source: str
    dtype: str
    alias: str = ""  # empty → cast in-place (keep original name)


@dataclass
class SplitArraySpec:
    source: str
    separator: str
    element_dtype: str
    alias: str


@dataclass
class ColumnSpec:
    name: str
    index: int
    dtype: str


@dataclass
class AggSpec:
    col: str        # column to aggregate; use "*" for count(*)
    fn: str         # "max" | "min" | "avg" | "sum" | "count" | "countDistinct"
    alias: str
    round_scale: Optional[int] = None


@dataclass
class DerivedSpec:
    alias: str
    expr: str


# ---------------------------------------------------------------------------
# Aggregation helper
# ---------------------------------------------------------------------------

def _build_agg(spec: AggSpec):
    col_expr = sf.lit(1) if spec.col == "*" else sf.col(spec.col)
    fn_map = {
        "max":           sf.max,
        "min":           sf.min,
        "avg":           sf.avg,
        "sum":           sf.sum,
        "count":         sf.count,
        "countDistinct": sf.countDistinct,
    }
    fn = fn_map.get(spec.fn)
    if fn is None:
        raise ValueError(f"Unknown aggregation fn '{spec.fn}'. Supported: {list(fn_map)}")
    result = fn(col_expr)
    if spec.round_scale is not None:
        result = sf.round(result, spec.round_scale)
    return result.alias(spec.alias)


# ---------------------------------------------------------------------------
# Step implementations
# ---------------------------------------------------------------------------

class CastStep(Step):
    def __init__(self, specs: List[CastSpec]) -> None:
        self._specs = specs

    def run(self, df: DataFrame, entity: str) -> DataFrame:
        cast_map = {spec.source: (spec.alias or spec.source, spec.dtype) for spec in self._specs}
        return df.select([
            sf.col(c).cast(_spark_type(cast_map[c][1])).alias(cast_map[c][0])
            if c in cast_map else sf.col(c)
            for c in df.columns
        ])


class SplitArrayStep(Step):
    def __init__(self, specs: List[SplitArraySpec]) -> None:
        self._specs = specs

    def run(self, df: DataFrame, entity: str) -> DataFrame:
        for spec in self._specs:
            df = df.withColumn(
                spec.alias,
                sf.split(sf.col(spec.source), spec.separator).cast(
                    ArrayType(_spark_type(spec.element_dtype))
                ),
            )
        return df


class ExplodeStep(Step):
    def __init__(
        self,
        explode_column: str,
        columns: List[ColumnSpec],
        filter_expr: Optional[str] = None,
    ) -> None:
        self._explode_column = explode_column
        self._columns = columns
        self._filter_expr = filter_expr

    def run(self, df: DataFrame, entity: str) -> DataFrame:
        row_schema = ArrayType(ArrayType(StringType()))
        df = (
            df.withColumn("_rows", sf.from_json(sf.col(self._explode_column), row_schema))
              .withColumn("_row", sf.explode("_rows"))
              .drop("_rows", self._explode_column)
        )
        if self._filter_expr:
            df = df.filter(self._filter_expr)
        return df.select(
            [sf.col(c) for c in df.columns if c != "_row"] + [
                sf.col("_row")[spec.index].cast(_spark_type(spec.dtype)).alias(spec.name)
                for spec in self._columns
            ]
        )


class AggregateStep(Step):
    def __init__(self, group_by: List[str], aggregations: List[AggSpec]) -> None:
        self._group_by = group_by
        self._aggregations = aggregations

    def run(self, df: DataFrame, entity: str) -> DataFrame:
        agg_exprs = [_build_agg(spec) for spec in self._aggregations]
        return df.groupBy(*self._group_by).agg(*agg_exprs)


class DeriveStep(Step):
    def __init__(self, specs: List[DerivedSpec]) -> None:
        self._specs = specs

    def run(self, df: DataFrame, entity: str) -> DataFrame:
        for spec in self._specs:
            df = df.withColumn(spec.alias, sf.expr(spec.expr))
        return df


class RenameStep(Step):
    def __init__(self, rename_map: dict) -> None:
        self._rename_map = rename_map

    def run(self, df: DataFrame, entity: str) -> DataFrame:
        return df.withColumnsRenamed(self._rename_map)


class ExplodeArrayStep(Step):
    """Explode a flat array column into rows. One output row per element.

    NULL or empty arrays produce zero output rows (Spark's `explode` semantics).
    The source array column is dropped after exploding.
    """

    def __init__(self, source: str, alias: str) -> None:
        self._source = source
        self._alias = alias

    def run(self, df: DataFrame, entity: str) -> DataFrame:
        return (
            df.withColumn(self._alias, sf.explode(sf.col(self._source)))
              .drop(self._source)
        )

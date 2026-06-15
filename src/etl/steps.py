from __future__ import annotations

import re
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
# Native-Spark name normalization (parity with utils.text.normalize_name for
# common Latin-script accented characters; no Python UDF round-trip).
# ---------------------------------------------------------------------------

_ACCENT_FROM = "ÁÀÄÂÃÅáàäâãåÉÈËÊéèëêÍÌÏÎíìïîÓÒÖÔÕóòöôõÚÙÜÛúùüûÑñÇç"
_ACCENT_TO = "AAAAAAaaaaaaEEEEeeeeIIIIiiiiOOOOOoooooUUUUuuuuNnCc"


def _normalize_column(col):
    """Native-Spark equivalent of utils.text.normalize_name. Returns a Column."""
    return sf.trim(
        sf.lower(
            sf.regexp_replace(
                sf.translate(col, _ACCENT_FROM, _ACCENT_TO),
                r"\s+", " ",
            )
        )
    )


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


class SelectStep(Step):
    """Whitelist projection: keep only the listed columns, drop the rest.

    Safer than DropStep when the upstream schema may grow — new fields are
    excluded by default instead of leaking through.
    """

    def __init__(self, columns: List[str]) -> None:
        self._columns = columns

    def run(self, df: DataFrame, entity: str) -> DataFrame:
        return df.select(*[sf.col(c) for c in self._columns])


class DropStep(Step):
    """Blacklist projection: remove the listed columns, keep the rest.

    Silently ignores columns that aren't present, so the same instance can be
    reused across collections whose schemas overlap only partially.
    """

    def __init__(self, columns: List[str]) -> None:
        self._columns = columns

    def run(self, df: DataFrame, entity: str) -> DataFrame:
        return df.drop(*self._columns)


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


class UnpivotStep(Step):
    """Wide-to-long reshape. For each input row, emits one output row per
    column in `value_columns`, populating `var_name` (with the source column
    name) and `value_name` (with the value).

    Equivalent to pandas DataFrame.melt or SQL UNPIVOT.
    """

    def __init__(
        self,
        id_columns: List[str],
        value_columns: List[str],
        var_name: str = "variable",
        value_name: str = "value",
    ) -> None:
        self._id_columns = id_columns
        self._value_columns = value_columns
        self._var_name = var_name
        self._value_name = value_name

    def run(self, df: DataFrame, entity: str) -> DataFrame:
        stack_args = ", ".join(
            f"'{column}', `{column}`" for column in self._value_columns
        )
        stack_expr = (
            f"stack({len(self._value_columns)}, {stack_args}) "
            f"AS (`{self._var_name}`, `{self._value_name}`)"
        )
        select_cols = [sf.col(column) for column in self._id_columns] + [sf.expr(stack_expr)]
        return df.select(*select_cols)


class UnionStep(Step):
    """Run multiple parallel sub-step-lists against the input DataFrame and
    unionByName their outputs. Each branch sees the original input.

    Useful for fan-out reshapes like alias explosion where the same input
    feeds three different transforms whose outputs share a target schema.
    """

    def __init__(self, branches: List[List[Step]]) -> None:
        self._branches = branches

    def run(self, df: DataFrame, entity: str) -> DataFrame:
        outputs = [self._run_branch(df, entity, branch) for branch in self._branches]
        result = outputs[0]
        for other in outputs[1:]:
            result = result.unionByName(other, allowMissingColumns=False)
        return result

    @staticmethod
    def _run_branch(df: DataFrame, entity: str, branch: List[Step]) -> DataFrame:
        for step in branch:
            df = step.run(df, entity)
        return df


class FilterStep(Step):
    """Apply a Spark SQL WHERE expression."""

    def __init__(self, expr: str) -> None:
        self._expr = expr

    def run(self, df: DataFrame, entity: str) -> DataFrame:
        return df.filter(self._expr)


class NormalizeStep(Step):
    """Native-Spark normalization (lower + accent strip + whitespace collapse)
    of a column, written to ``alias``.

    Equivalent to ``utils.text.normalize_name`` for common Latin-script
    accented characters, without a Python UDF round-trip.
    """

    def __init__(self, source: str, alias: Optional[str] = None) -> None:
        self._source = source
        self._alias = alias or source

    def run(self, df: DataFrame, entity: str) -> DataFrame:
        return df.withColumn(self._alias, _normalize_column(sf.col(self._source)))


class GenerateIdStep(Step):
    """Generate a deterministic MD5 identifier from normalized source columns."""

    def __init__(self, sources: List[str], alias: str) -> None:
        self._sources = sources
        self._alias = alias

    def run(self, df: DataFrame, entity: str) -> DataFrame:
        missing = set(self._sources) - set(df.columns)
        if missing:
            raise ValueError(f"GenerateIdStep: source columns missing: {sorted(missing)}")

        normalized = [
            sf.coalesce(sf.lower(sf.trim(sf.col(source).cast("string"))), sf.lit(""))
            for source in self._sources
        ]
        return df.withColumn(self._alias, sf.md5(sf.concat_ws("|", *normalized)))


class AlignSchemaStep(Step):
    """Cast existing columns, fill missing columns with nulls, and order output."""

    def __init__(self, schema: List[tuple[str, str]]) -> None:
        self._schema = schema

    def run(self, df: DataFrame, entity: str) -> DataFrame:
        return df.select(
            *[
                (
                    sf.col(column).cast(value_type)
                    if column in df.columns
                    else sf.lit(None).cast(value_type)
                ).alias(column)
                for column, value_type in self._schema
            ]
        )


class EnsureColumnsStep(Step):
    """Add missing typed null columns without changing existing columns."""

    def __init__(self, schema: List[tuple[str, str]]) -> None:
        self._schema = schema

    def run(self, df: DataFrame, entity: str) -> DataFrame:
        for column, value_type in self._schema:
            if column not in df.columns:
                df = df.withColumn(column, sf.lit(None).cast(value_type))
        return df


class MapDimensionStep(Step):
    """Attach dimension columns through an exploded accepted-value mapping.

    Mapping dimensions must contain ``accepted_value``, ``is_default``, and
    every requested attachment column. Exactly one default row is required.
    """

    def __init__(
        self,
        target: str,
        source_column: str,
        attach: List[str],
        filter: bool = False,
    ) -> None:
        self._target = target
        self._source_column = source_column
        self._attach = attach
        self._filter = filter

    def run(self, df: DataFrame, entity: str) -> DataFrame:
        if self._source_column not in df.columns:
            raise ValueError(f"MapDimensionStep: source column '{self._source_column}' missing")

        mapping = df.sparkSession.table(self._target)
        required = {"accepted_value", "is_default", *self._attach}
        missing = required - set(mapping.columns)
        if missing:
            raise ValueError(f"MapDimensionStep: mapping columns missing: {sorted(missing)}")

        normalized = "__map_dimension_normalized"
        matched = "__map_dimension_matched"
        attach_aliases = {column: f"__map_dimension_{column}" for column in self._attach}
        lookup = (
            mapping.filter(~sf.col("is_default"))
            .withColumn(normalized, _normalize_column(sf.col("accepted_value")))
            .select(
                normalized,
                sf.lit(True).alias(matched),
                *[
                    sf.col(column).alias(attach_aliases[column])
                    for column in self._attach
                ],
            )
        )
        result = (
            df.drop(*self._attach)
            .withColumn(normalized, _normalize_column(sf.col(self._source_column)))
            .join(lookup, normalized, "left")
        )
        if self._filter:
            result = result.filter(sf.col(matched))
        else:
            default = mapping.filter(sf.col("is_default")).first()
            for column in self._attach:
                result = result.withColumn(
                    attach_aliases[column],
                    sf.when(
                        sf.col(matched),
                        sf.col(attach_aliases[column]),
                    ).otherwise(sf.lit(default[column])),
                )

        return result.select(
            *[
                sf.col(column)
                for column in result.columns
                if column not in {normalized, matched, *attach_aliases.values()}
            ],
            *[
                sf.col(attach_aliases[column]).alias(column)
                for column in self._attach
            ],
        )


class MapTokenStep(Step):
    """Map literal complete tokens from one text column into target columns."""

    def __init__(
        self,
        source_column: str,
        mappings: dict[str, str],
        target_columns: List[str],
        condition: Optional[str] = None,
    ) -> None:
        self._source_column = source_column
        self._mappings = mappings
        self._target_columns = target_columns
        self._condition = condition

    def run(self, df: DataFrame, entity: str) -> DataFrame:
        source = sf.lower(sf.coalesce(sf.col(self._source_column).cast("string"), sf.lit("")))
        mapped = sf.lit(None).cast("string")
        for token, value in reversed(self._mappings.items()):
            pattern = rf"(^|[^a-z0-9]){re.escape(token.lower())}([^a-z0-9]|$)"
            mapped = sf.when(source.rlike(pattern), sf.lit(value)).otherwise(mapped)

        should_map = mapped.isNotNull()
        if self._condition:
            should_map = sf.expr(self._condition) & should_map
        return df.withColumns(
            {
                target: sf.when(should_map, mapped).otherwise(sf.col(target))
                for target in self._target_columns
            }
        )


class LookupStep(Step):
    """Generic dimension lookup. Joins df against a Spark catalog table
    by key, attaches one or more columns, optionally normalizes both
    sides of the key, and warns/nulls/drops/fails on unmatched rows.

    Behavior of `on_miss`:
        - "warn": keep row, set attached cols to NULL, log distinct unmatched
                  left-side values once per run.
        - "null": keep row, set attached cols to NULL, no log.
        - "drop": filter out unmatched rows.
        - "fail": raise ValueError if any row is unmatched.
    """

    _VALID_ON_MISS = {"warn", "null", "drop", "fail"}

    def __init__(
        self,
        target: str,
        left_on: str,
        right_on: str,
        attach: List[str],
        normalize: bool = True,
        on_miss: str = "warn",
        drop_left: bool = True,
    ) -> None:
        if on_miss not in self._VALID_ON_MISS:
            raise ValueError(
                f"Invalid on_miss '{on_miss}'. Must be one of {self._VALID_ON_MISS}."
            )
        self._target = target
        self._left_on = left_on
        self._right_on = right_on
        self._attach = attach
        self._normalize = normalize
        self._on_miss = on_miss
        self._drop_left = drop_left

    def run(self, df: DataFrame, entity: str) -> DataFrame:
        from loguru import logger
        from ..utils.config import config as _config

        spark = _config.get_spark()
        target_df = spark.table(self._target).select(self._right_on, *self._attach)

        join_key = self._left_on
        if self._normalize:
            join_key = "_lookup_left_normalized"
            df = df.withColumn(join_key, _normalize_column(sf.col(self._left_on)))

        joined = df.join(
            target_df,
            on=df[join_key] == target_df[self._right_on],
            how="left",
        ).drop(target_df[self._right_on])

        if self._normalize:
            joined = joined.drop(join_key)

        unmatched_col = self._attach[0]

        if self._on_miss == "fail":
            unmatched_count = joined.filter(sf.col(unmatched_col).isNull()).count()
            if unmatched_count > 0:
                raise ValueError(
                    f"LookupStep: {unmatched_count} row(s) unmatched against {self._target}"
                )
        elif self._on_miss == "drop":
            joined = joined.filter(sf.col(unmatched_col).isNotNull())
        elif self._on_miss == "warn":
            unmatched = (
                joined.filter(sf.col(unmatched_col).isNull())
                      .select(self._left_on)
                      .distinct()
                      .collect()
            )
            for row in unmatched:
                logger.warning(
                    f"[LookupStep target={self._target}] unmatched {self._left_on}='{row[self._left_on]}'"
                )

        if self._drop_left:
            joined = joined.drop(self._left_on)

        return joined

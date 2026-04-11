"""
Generic query / sub-query engine for medallion ETL.

A ``CollectionQuery`` fully describes how to promote one Firestore collection
through the Silver and Gold layers.  All logic lives in ``apply_silver_etl`` and
``apply_gold_etl``; the *query* is pure configuration — no Python code is needed
to add a new collection.

Anatomy
-------
CollectionQuery          ← one per Firestore collection
  ├─ casts               ← top-level column type casts (Silver)
  ├─ split_arrays        ← string-split → typed array column (Silver)
  ├─ explode_column      ← JSON array-of-arrays column to unpack (Silver)
  ├─ subqueries          ← one per data segment (e.g. device type)
  │    ├─ filter_expr    ← Spark SQL filter selecting this segment
  │    ├─ columns        ← ColumnSpec list: extract by index from exploded row
  │    └─ aggregations   ← AggSpec list: Gold group-level metrics for this segment
  ├─ group_by            ← shared Gold groupBy keys (across all subqueries)
  └─ gold_derived        ← DerivedSpec list: computed Gold columns (via sf.expr)

Silver pass (apply_silver_etl)
--------------------------
1. Apply ``casts`` — type-cast top-level columns in place.
2. Apply ``split_arrays`` — split a string column into a typed array column.
3. If ``explode_column`` is set:
   a. Parse it as a JSON array-of-arrays (ArrayType(ArrayType(StringType()))).
   b. Explode the outer array; each element becomes ``_row``.
   c. For each subquery: filter rows → extract ColumnSpec fields by index → drop ``_row``.
   d. Union all subquery DataFrames (allowMissingColumns=True).
4. Add ``_layer = 'silver'`` and ``_validated_at`` metadata.

Gold pass (apply_gold_etl)
----------------------
1. If ``group_by`` is non-empty:
   a. For each subquery: filter → groupBy(group_by) → agg(subquery.aggregations).
   b. Union all subquery aggregations (allowMissingColumns=True).
2. Apply ``gold_derived`` — each DerivedSpec adds one column via ``sf.expr(spec.expr)``.
3. Set ``_layer = 'gold'`` and ``_transformed_at`` metadata.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from typing import Dict, List, Optional

import pyspark.sql.functions as sf
from pyspark.sql import DataFrame
from pyspark.sql.types import (
    ArrayType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
)
from loguru import logger


# ---------------------------------------------------------------------------
# Type helpers
# ---------------------------------------------------------------------------

_DTYPE_MAP = {
    "integer": IntegerType(),
    "int":     IntegerType(),
    "long":    LongType(),
    "double":  DoubleType(),
    "float":   DoubleType(),
    "string":  StringType(),
    "str":     StringType(),
}


def _spark_type(name: str):
    t = _DTYPE_MAP.get(name.lower())
    if t is None:
        raise ValueError(f"Unknown dtype '{name}'. Supported: {list(_DTYPE_MAP)}")
    return t


# ---------------------------------------------------------------------------
# Spec dataclasses
# ---------------------------------------------------------------------------

@dataclass
class ColumnSpec:
    """Extract one field from an exploded JSON array row by positional index."""
    name: str
    index: int
    dtype: str  # "integer" | "double" | "string" | "long"


@dataclass
class CastSpec:
    """Cast an existing top-level column to a new type (optionally rename it)."""
    source: str
    dtype: str
    alias: str = ""  # if empty, casts in-place (keeps original name)


@dataclass
class SplitArraySpec:
    """Split a string column by a separator into a typed array column."""
    source: str
    separator: str
    element_dtype: str
    alias: str


@dataclass
class AggSpec:
    """One aggregation function applied during the Gold groupBy step."""
    col: str    # column to aggregate; use "*" for count(*)
    fn: str     # "max" | "min" | "avg" | "sum" | "count" | "countDistinct"
    alias: str
    round_scale: Optional[int] = None  # if set, wraps result in round(..., scale)


@dataclass
class DerivedSpec:
    """A computed column added during the Gold pass via a Spark SQL expression."""
    alias: str
    expr: str   # any valid Spark SQL expression — evaluated via sf.expr()


@dataclass
class SubQuery:
    """
    One data segment within a collection.

    Examples
    --------
    - Encoder repetitions within ``entrenamientos`` (filter: dispositivo = 'encoder')
    - Jumping repetitions within ``entrenamientos`` (filter: dispositivo = 'jumping')
    - All rows within ``perfiles`` (no filter)
    """
    filter_expr: Optional[str] = None
    columns: List[ColumnSpec] = field(default_factory=list)
    aggregations: List[AggSpec] = field(default_factory=list)


@dataclass
class CollectionQuery:
    """Full Bronze → Silver → Gold specification for one Firestore collection."""
    name: str
    # Silver
    casts: List[CastSpec] = field(default_factory=list)
    split_arrays: List[SplitArraySpec] = field(default_factory=list)
    explode_column: Optional[str] = None
    subqueries: List[SubQuery] = field(default_factory=list)
    # Gold
    group_by: List[str] = field(default_factory=list)
    gold_derived: List[DerivedSpec] = field(default_factory=list)


# ---------------------------------------------------------------------------
# Aggregation function registry
# ---------------------------------------------------------------------------

def _build_agg(spec: AggSpec):
    """Return a PySpark Column expression for an AggSpec."""
    col_expr = sf.lit(1) if spec.col == "*" else sf.col(spec.col)

    fn_map = {
        "max":          sf.max,
        "min":          sf.min,
        "avg":          sf.avg,
        "sum":          sf.sum,
        "count":        sf.count,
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
# apply_silver_etl
# ---------------------------------------------------------------------------

def apply_silver_etl(df: DataFrame, query: CollectionQuery) -> DataFrame:
    """
    Promote a Bronze DataFrame to Silver according to *query*.

    Operations are applied in this order:
    1. Type casts (``query.casts``)
    2. String-split array columns (``query.split_arrays``)
    3. JSON explode + column extraction (``query.explode_column`` + ``query.subqueries``)
    4. Silver metadata columns
    """
    # 1. Type casts
    for spec in query.casts:
        target = spec.alias or spec.source
        if spec.alias and spec.alias != spec.source:
            df = df.withColumn(target, sf.col(spec.source).cast(_spark_type(spec.dtype)))
        else:
            df = df.withColumn(spec.source, sf.col(spec.source).cast(_spark_type(spec.dtype)))

    # 2. Split-array columns
    for spec in query.split_arrays:
        df = df.withColumn(
            spec.alias,
            sf.split(sf.col(spec.source), spec.separator).cast(
                ArrayType(_spark_type(spec.element_dtype))
            ),
        )

    # 3. JSON explode + subquery column extraction
    if query.explode_column:
        row_schema = ArrayType(ArrayType(StringType()))
        df = df.withColumn("_rows", sf.from_json(sf.col(query.explode_column), row_schema)) \
               .withColumn("_row", sf.explode("_rows")) \
               .drop("_rows", query.explode_column)

        segments: List[DataFrame] = []
        for sub in query.subqueries:
            seg = df.filter(sub.filter_expr) if sub.filter_expr else df
            for col_spec in sub.columns:
                seg = seg.withColumn(
                    col_spec.name,
                    sf.col("_row").getItem(col_spec.index).cast(_spark_type(col_spec.dtype)),
                )
            seg = seg.drop("_row")
            segments.append(seg)

        if segments:
            df = segments[0]
            for seg in segments[1:]:
                df = df.unionByName(seg, allowMissingColumns=True)

    # 4. Silver metadata
    ts = datetime.now().isoformat()
    df = df.withColumn("_layer", sf.lit("silver")) \
           .withColumn("_validated_at", sf.lit(ts))

    logger.info(f"[{query.name}] Silver: {df.count()} rows")
    return df


# ---------------------------------------------------------------------------
# apply_gold_etl
# ---------------------------------------------------------------------------

def apply_gold_etl(df: DataFrame, query: CollectionQuery) -> DataFrame:
    """
    Promote a Silver DataFrame to Gold according to *query*.

    Operations are applied in this order:
    1. GroupBy + aggregation (when ``query.group_by`` is non-empty)
       — one pass per subquery (allows different agg sets per segment),
         results are unioned.
    2. Derived columns (``query.gold_derived``) via ``sf.expr()``.
    3. Gold metadata columns.
    """
    ts = datetime.now().isoformat()

    # 1. GroupBy aggregation
    if query.group_by:
        segments: List[DataFrame] = []
        for sub in query.subqueries:
            if not sub.aggregations:
                continue
            seg = df.filter(sub.filter_expr) if sub.filter_expr else df
            agg_exprs = [_build_agg(a) for a in sub.aggregations]
            seg = seg.groupBy(*query.group_by).agg(*agg_exprs)
            # Re-attach segment identity if filtered by a column
            if sub.filter_expr:
                # Extract the value literal from simple "col = 'value'" exprs for labelling
                try:
                    val = sub.filter_expr.split("=")[1].strip().strip("'\"")
                    seg = seg.withColumn("dispositivo", sf.lit(val))
                except Exception:
                    pass
            segments.append(seg)

        if segments:
            df = segments[0]
            for seg in segments[1:]:
                df = df.unionByName(seg, allowMissingColumns=True)

    # 2. Derived columns
    for spec in query.gold_derived:
        df = df.withColumn(spec.alias, sf.expr(spec.expr))

    # 3. Gold metadata
    df = df.withColumn("_layer", sf.lit("gold")) \
           .withColumn("_transformed_at", sf.lit(ts))

    logger.info(f"[{query.name}] Gold: {df.count()} rows")
    return df

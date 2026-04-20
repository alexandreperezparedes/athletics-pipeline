# ETL Steps Protocol & Orchestration Restructure Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Extract a shared `Step` protocol into `src/etl/`, move reusable transformation logic from `src/orchestration/query.py` into `src/etl/steps.py`, standardise `DataValidator`/`DataTransformer` to implement that protocol, and reorganise `src/orchestration/` into a `core/` + `flows/` sub-package structure.

**Architecture:** A single `Step` protocol defines `run(df, entity) -> DataFrame`; all ETL classes and generic step implementations conform to it. Generic step classes (`CastStep`, `SplitArrayStep`, `ExplodeStep`, `AggregateStep`, `DeriveStep`) live in `src/etl/steps.py` and replace the `CollectionQuery` engine in `orchestration/query.py`. Orchestration is split into `core/` (infrastructure) and `flows/` (instances + configs), keeping `flows.py` as the unchanged CLI entry point.

**Tech Stack:** PySpark 3.5.x, Python 3.11+, pytest, uv

---

## File Structure

**New files:**
- `src/etl/base.py` — `Step` protocol (single interface for all ETL steps)
- `src/etl/steps.py` — spec dataclasses + generic step implementations (`CastStep`, `SplitArrayStep`, `ExplodeStep`, `AggregateStep`, `DeriveStep`)
- `src/orchestration/core/__init__.py` — empty package marker
- `src/orchestration/core/builder.py` — `build_flow` factory + Prefect wrappers (moved from `orchestration/builder.py`, updated to call `step.run()`)
- `src/orchestration/flows/__init__.py` — empty package marker
- `src/orchestration/flows/athletics_etl.py` — `etl_flow` instance (moved, uses `DataValidator()`/`DataTransformer()`)
- `src/orchestration/flows/adr/__init__.py` — empty package marker
- `src/orchestration/flows/adr/queries.py` — step lists per Firestore collection (replaces `adr_queries.py` + `CollectionQuery`)
- `src/orchestration/flows/adr/etl.py` — ADR Bronze ingest + Silver/Gold promotion loops (moved + updated)

**Modified files:**
- `src/etl/validate.py` — add `DataValidator.run(df, entity) -> DataFrame`; change `validate_data` to return `DataFrame` (log report, no tuple)
- `src/etl/transform.py` — add `DataTransformer.run(df, entity) -> DataFrame`
- `src/orchestration/flows.py` — update imports to new sub-package paths; fix `_run_pipeline` to not unpack tuple from `validate_data`
- `tests/test_etl.py` — update for new `run()` API, new import paths, and `validate_data` non-tuple return

**Deleted files:**
- `src/orchestration/query.py`
- `src/orchestration/adr_queries.py`
- `src/orchestration/adr_etl.py`
- `src/orchestration/athletics_etl.py`
- `src/orchestration/builder.py`

---

## Task 1: Step Protocol (`src/etl/base.py`)

**Files:**
- Create: `src/etl/base.py`

- [ ] **Step 1: Create `src/etl/base.py`**

```python
from typing import Protocol
from pyspark.sql import DataFrame


class Step(Protocol):
    def run(self, df: DataFrame, entity: str) -> DataFrame: ...
```

- [ ] **Step 2: Verify the module imports cleanly**

Run: `uv run python -c "from src.etl.base import Step; print('OK')"`
Expected: `OK`

- [ ] **Step 3: Commit**

```bash
git add src/etl/base.py
git commit -m "feat(etl): add Step protocol"
```

---

## Task 2: Generic Step Classes (`src/etl/steps.py`)

**Files:**
- Create: `src/etl/steps.py`

The spec dataclasses (`CastSpec`, `SplitArraySpec`, `ColumnSpec`, `AggSpec`, `DerivedSpec`) and type helpers are migrated verbatim from `src/orchestration/query.py`. Each Step class wraps the corresponding block of `apply_silver_etl` / `apply_gold_etl` logic.

- [ ] **Step 1: Write the failing tests in `tests/test_steps.py`**

```python
"""Tests for src/etl/steps.py generic step classes."""
import sys
from pathlib import Path
import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))

from src.utils.config import config
from src.etl.steps import (
    CastSpec, CastStep,
    SplitArraySpec, SplitArrayStep,
    ColumnSpec, ExplodeStep,
    AggSpec, AggregateStep,
    DerivedSpec, DeriveStep,
)


@pytest.fixture(scope="module")
def spark():
    return config.get_spark()


class TestCastStep:
    def test_casts_column_and_renames(self, spark):
        df = spark.createDataFrame([("42",)], ["valor"])
        step = CastStep([CastSpec("valor", "double", "valor_num")])
        result = step.run(df, "any")
        assert "valor_num" in result.columns
        assert "valor" not in result.columns
        assert result.first()["valor_num"] == 42.0

    def test_casts_in_place_when_no_alias(self, spark):
        df = spark.createDataFrame([("7",)], ["count"])
        step = CastStep([CastSpec("count", "integer", "")])
        result = step.run(df, "any")
        assert result.first()["count"] == 7
        assert result.schema["count"].dataType.typeName() == "integer"


class TestSplitArrayStep:
    def test_splits_string_into_typed_array(self, spark):
        df = spark.createDataFrame([("1.0,2.5,3.0",)], ["series"])
        step = SplitArrayStep([SplitArraySpec("series", ",", "double", "values")])
        result = step.run(df, "any")
        assert "values" in result.columns
        assert result.first()["values"] == [1.0, 2.5, 3.0]


class TestExplodeStep:
    def test_explodes_json_array_of_arrays(self, spark):
        import json
        rows = [[1, 10], [2, 20]]
        df = spark.createDataFrame([(json.dumps(rows),)], ["data"])
        cols = [ColumnSpec("rep", 0, "integer"), ColumnSpec("load", 1, "double")]
        step = ExplodeStep(explode_column="data", columns=cols)
        result = step.run(df, "any")
        assert result.count() == 2
        assert set(result.columns) == {"rep", "load"}
        rows_out = sorted(result.collect(), key=lambda r: r["rep"])
        assert rows_out[0]["rep"] == 1
        assert rows_out[1]["load"] == 20.0

    def test_filter_expr_applied(self, spark):
        import json
        rows = [[1, "encoder"], [2, "jumping"]]
        df = spark.createDataFrame(
            [(json.dumps(rows), "encoder"), (json.dumps(rows), "jumping")],
            ["data", "dispositivo"],
        )
        cols = [ColumnSpec("index", 0, "integer")]
        step = ExplodeStep(explode_column="data", columns=cols, filter_expr="dispositivo = 'encoder'")
        result = step.run(df, "any")
        assert all(r["dispositivo"] == "encoder" for r in result.collect())


class TestAggregateStep:
    def test_groupby_and_agg(self, spark):
        data = [("A", 10.0), ("A", 20.0), ("B", 5.0)]
        df = spark.createDataFrame(data, ["group", "value"])
        step = AggregateStep(
            group_by=["group"],
            aggregations=[AggSpec("value", "sum", "total", None)],
        )
        result = step.run(df, "any")
        row_a = result.filter(result.group == "A").first()
        assert row_a["total"] == 30.0

    def test_round_scale_applied(self, spark):
        data = [("A", 1.0), ("A", 2.0)]
        df = spark.createDataFrame(data, ["group", "value"])
        step = AggregateStep(
            group_by=["group"],
            aggregations=[AggSpec("value", "avg", "mean", 1)],
        )
        result = step.run(df, "any")
        assert result.first()["mean"] == 1.5


class TestDeriveStep:
    def test_adds_derived_column(self, spark):
        df = spark.createDataFrame([(10.0, 8.0)], ["current", "previous"])
        step = DeriveStep([DerivedSpec("diff", "round(current - previous, 2)")])
        result = step.run(df, "any")
        assert "diff" in result.columns
        assert result.first()["diff"] == 2.0
```

- [ ] **Step 2: Run tests to confirm they fail**

Run: `uv run pytest tests/test_steps.py -v`
Expected: `ModuleNotFoundError: No module named 'src.etl.steps'`

- [ ] **Step 3: Create `src/etl/steps.py`**

```python
from __future__ import annotations

from dataclasses import dataclass, field
from typing import List, Optional

import pyspark.sql.functions as sf
from pyspark.sql import DataFrame
from pyspark.sql.types import ArrayType, DoubleType, IntegerType, LongType, StringType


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

class CastStep:
    def __init__(self, specs: List[CastSpec]) -> None:
        self._specs = specs

    def run(self, df: DataFrame, entity: str) -> DataFrame:
        cast_map = {spec.source: (spec.alias or spec.source, spec.dtype) for spec in self._specs}
        return df.select([
            sf.col(c).cast(_spark_type(cast_map[c][1])).alias(cast_map[c][0])
            if c in cast_map else sf.col(c)
            for c in df.columns
        ])


class SplitArrayStep:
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


class ExplodeStep:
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


class AggregateStep:
    def __init__(self, group_by: List[str], aggregations: List[AggSpec]) -> None:
        self._group_by = group_by
        self._aggregations = aggregations

    def run(self, df: DataFrame, entity: str) -> DataFrame:
        agg_exprs = [_build_agg(spec) for spec in self._aggregations]
        return df.groupBy(*self._group_by).agg(*agg_exprs)


class DeriveStep:
    def __init__(self, specs: List[DerivedSpec]) -> None:
        self._specs = specs

    def run(self, df: DataFrame, entity: str) -> DataFrame:
        for spec in self._specs:
            df = df.withColumn(spec.alias, sf.expr(spec.expr))
        return df
```

- [ ] **Step 4: Run tests to confirm they pass**

Run: `uv run pytest tests/test_steps.py -v`
Expected: All tests PASS

- [ ] **Step 5: Commit**

```bash
git add src/etl/steps.py tests/test_steps.py
git commit -m "feat(etl): add generic step classes and spec dataclasses"
```

---

## Task 3: Refactor `DataValidator` to Step Protocol

**Files:**
- Modify: `src/etl/validate.py`
- Modify: `tests/test_etl.py`

The `DataValidator` class gains a `run(df, entity) -> DataFrame` method. The module-level `validate_data` is updated to return a plain `DataFrame` (the report is logged, not returned as a tuple). `validate_athletes` is kept unchanged as an internal method.

- [ ] **Step 1: Add failing tests for the new `run()` API**

Add to `tests/test_etl.py`, inside `class TestDataValidator`:

```python
def test_validator_run_method_returns_dataframe(self):
    from pyspark.sql import DataFrame
    spark = config.get_spark()
    data = [('A001', 'john', 'doe', 'm')]
    df = spark.createDataFrame(data, ['id', 'name', 'lastname', 'gender_short'])
    validator = DataValidator()
    result = validator.run(df, 'athletes')
    assert isinstance(result, DataFrame)
    assert result.first()['_layer'] == 'silver'

def test_validate_data_returns_dataframe_not_tuple(self):
    from src.etl.validate import validate_data
    from pyspark.sql import DataFrame
    spark = config.get_spark()
    data = [('A001', 'john', 'doe', 'm')]
    df = spark.createDataFrame(data, ['id', 'name', 'lastname', 'gender_short'])
    result = validate_data(df, 'athletes')
    assert isinstance(result, DataFrame)
```

- [ ] **Step 2: Run failing tests**

Run: `uv run pytest tests/test_etl.py::TestDataValidator -v`
Expected: `AttributeError: 'DataValidator' object has no attribute 'run'` and `AssertionError` (tuple returned instead of DataFrame)

- [ ] **Step 3: Update `src/etl/validate.py`**

Replace the entire file with:

```python
"""
Data validation module - Bronze to Silver layer.

ADR (Firebase) entities are processed by the ADR ETL pipeline in
``src/orchestration/flows/adr/etl.py`` using generic steps from
``src/etl/steps.py`` — no entity-specific code lives here.
"""
from datetime import datetime
from typing import Dict, Tuple

from pyspark.sql import DataFrame
import pyspark.sql.functions as sf
from loguru import logger

from ..utils.config import config


class DataValidator:
    """Validates data and promotes from Bronze to Silver layer."""

    def __init__(self, config_path: str = "configs/config.yaml"):
        self.spark = config.get_spark()

    def validate_athletes(self, df: DataFrame) -> Tuple[DataFrame, Dict]:
        logger.info(f"Validating {df.count()} athlete records for Silver layer")

        required_columns = ['id', 'name', 'lastname', 'gender_short']
        missing = [col for col in required_columns if col not in df.columns]
        if missing:
            raise ValueError(f"Missing required columns: {missing}")

        issues = []
        total_count = df.count()
        distinct_count = df.select('id').distinct().count()
        if distinct_count < total_count:
            issues.append(f"Found {total_count - distinct_count} duplicate athlete IDs")

        df_clean = df.dropDuplicates(['id']) \
                     .withColumn('_layer', sf.lit('silver')) \
                     .withColumn('_validated_at', sf.lit(datetime.now().isoformat()))

        report = {
            'layer': 'silver',
            'total_records': total_count,
            'valid_records': df_clean.count(),
            'removed_records': total_count - df_clean.count(),
            'issues': issues,
        }
        logger.info(f"Validation complete: {report['valid_records']} records promoted to Silver")
        return df_clean, report

    def run(self, df: DataFrame, entity: str) -> DataFrame:
        """Implements the Step protocol. Validates and promotes df to Silver."""
        if entity == 'athletes':
            df_clean, report = self.validate_athletes(df)
            logger.info(f"Validation report: {report}")
            return df_clean
        elif entity in ('performances', 'events'):
            return df.withColumn('_layer', sf.lit('silver')) \
                     .withColumn('_validated_at', sf.lit(datetime.now().isoformat()))
        else:
            raise ValueError(f"Unknown entity type: {entity}")


def validate_data(df: DataFrame, entity_type: str) -> DataFrame:
    """
    Promotes data from Bronze to Silver layer. Returns a clean DataFrame.

    Does NOT write to disk — the caller (flow) is responsible for persisting
    the result. Supported entity types: athletes, events, performances.
    """
    return DataValidator().run(df, entity_type)
```

- [ ] **Step 4: Update `tests/test_etl.py` — fix the existing `validate_data` call**

The existing test `test_validate_data_does_not_write_csv` calls `validate_data(df, 'athletes')` and does not use the return value — it stays valid. No changes needed there.

The existing `TestRunPipeline` tests call `_run_pipeline` which internally calls `validate_data`. After `flows.py` is updated in Task 9, these will be consistent. Run only the validator tests for now.

- [ ] **Step 5: Run tests**

Run: `uv run pytest tests/test_etl.py::TestDataValidator -v`
Expected: All PASS

- [ ] **Step 6: Commit**

```bash
git add src/etl/validate.py tests/test_etl.py
git commit -m "feat(etl): add DataValidator.run() implementing Step protocol, validate_data returns DataFrame"
```

---

## Task 4: Refactor `DataTransformer` to Step Protocol

**Files:**
- Modify: `src/etl/transform.py`
- Modify: `tests/test_etl.py`

- [ ] **Step 1: Add failing tests for the `run()` method**

Add to `tests/test_etl.py`, inside `class TestDataTransformer`:

```python
def test_transformer_run_method_returns_dataframe(self):
    from pyspark.sql import DataFrame
    spark = config.get_spark()
    data = [('A001', 'juan', 'garcia', 'm', 'Jumper')]
    df = spark.createDataFrame(data, ['id', 'name', 'lastname', 'gender_short', 'profile'])
    transformer = DataTransformer()
    result = transformer.run(df, 'athletes')
    assert isinstance(result, DataFrame)
    assert result.first()['_layer'] == 'gold'
    assert result.first()['name'] == 'Juan'
```

- [ ] **Step 2: Run failing test**

Run: `uv run pytest tests/test_etl.py::TestDataTransformer::test_transformer_run_method_returns_dataframe -v`
Expected: `AttributeError: 'DataTransformer' object has no attribute 'run'`

- [ ] **Step 3: Update `src/etl/transform.py`**

Replace the entire file with:

```python
"""
Data transformation module - Silver to Gold layer.

ADR (Firebase) entities are processed by the ADR ETL pipeline in
``src/orchestration/flows/adr/etl.py`` using generic steps from
``src/etl/steps.py`` — no entity-specific code lives here.
"""
from datetime import datetime
from pyspark.sql import DataFrame
import pyspark.sql.functions as sf
from loguru import logger
from ..utils.config import config


class DataTransformer:
    """Transforms and enriches data for Gold layer (business-ready)."""

    def __init__(self, config_path: str = "configs/config.yaml"):
        self.spark = config.get_spark()

    def transform_athletes(self, df: DataFrame) -> DataFrame:
        logger.info(f"Transforming {df.count()} athlete records for Gold layer")

        if 'name' in df.columns:
            df = df.withColumn('name', sf.initcap(sf.trim(sf.col('name'))))
        if 'lastname' in df.columns:
            df = df.withColumn('lastname', sf.initcap(sf.trim(sf.col('lastname'))))
        if 'name' in df.columns and 'lastname' in df.columns:
            df = df.withColumn('full_name', sf.concat(sf.col('name'), sf.lit(' '), sf.col('lastname')))
        if 'gender_short' in df.columns:
            df = df.withColumn('gender_short', sf.upper(sf.col('gender_short')))
        if 'profile' in df.columns:
            df = df.withColumn('profile', sf.initcap(sf.col('profile')))

        df = df.withColumn('_layer', sf.lit('gold')) \
               .withColumn('_transformed_at', sf.lit(datetime.now().isoformat()))

        logger.info("Athlete transformation to Gold complete")
        return df

    def run(self, df: DataFrame, entity: str) -> DataFrame:
        """Implements the Step protocol. Transforms df to Gold layer."""
        if entity == 'athletes':
            return self.transform_athletes(df)
        elif entity in ('performances', 'events'):
            return df.withColumn('_layer', sf.lit('gold')) \
                     .withColumn('_transformed_at', sf.lit(datetime.now().isoformat()))
        else:
            raise ValueError(f"Unknown entity type: {entity}")


def transform_data(df: DataFrame, entity_type: str) -> DataFrame:
    """
    Promotes data from Silver to Gold layer. Returns a transformed DataFrame.

    Does NOT write to disk — the caller (flow) is responsible for persisting
    the result. Supported entity types: athletes, events, performances.
    """
    return DataTransformer().run(df, entity_type)
```

- [ ] **Step 4: Run all ETL tests**

Run: `uv run pytest tests/test_etl.py::TestDataTransformer -v`
Expected: All PASS

- [ ] **Step 5: Commit**

```bash
git add src/etl/transform.py tests/test_etl.py
git commit -m "feat(etl): add DataTransformer.run() implementing Step protocol"
```

---

## Task 5: Move and Update Builder (`src/orchestration/core/builder.py`)

**Files:**
- Create: `src/orchestration/core/__init__.py`
- Create: `src/orchestration/core/builder.py`

The logic is identical to `src/orchestration/builder.py` except:
1. `build_flow` now calls `step.run(df, entity)` instead of `fn(df, entity)`.
2. Tuple-unwrapping is removed (steps always return DataFrame).
3. The `transform_data` import and export guard are removed (Step objects have no identity check).

- [ ] **Step 1: Create the package marker**

Create `src/orchestration/core/__init__.py` with empty content:

```python
```

- [ ] **Step 2: Create `src/orchestration/core/builder.py`**

```python
"""
Flow builder: Prefect-conditional wrappers and the generic ``build_flow`` factory.

This module contains only infrastructure — no project-specific flow instances.
Import ``build_flow``, ``_wrap_as_task``, or ``_wrap_as_flow`` from here to
define new flows in ``flows/``.
"""
from __future__ import annotations

from typing import Any, Callable, Dict, List, Optional

try:
    import prefect  # type: ignore
    from prefect import flow, task  # type: ignore
    from prefect.cache_policies import NO_CACHE  # type: ignore
    PREFECT_AVAILABLE = True
    PREFECT_VERSION = getattr(prefect, "__version__", "unknown")
except Exception:
    PREFECT_AVAILABLE = False
    PREFECT_VERSION = None
    NO_CACHE = None

try:
    from ...connectors import SourceConnector, SinkConnector
except Exception:
    from src.connectors import SourceConnector, SinkConnector  # type: ignore


def _wrap_as_task(fn: Callable, *, name: Optional[str] = None) -> Callable:
    """Return *fn* wrapped as a Prefect @task when Prefect is available, else return *fn* unchanged."""
    if not PREFECT_AVAILABLE:
        return fn
    return task(fn, name=name or fn.__name__, cache_policy=NO_CACHE)


def _wrap_as_flow(fn: Callable, *, name: Optional[str] = None) -> Callable:
    """Return *fn* wrapped as a Prefect @flow when Prefect is available, else return *fn* unchanged."""
    if not PREFECT_AVAILABLE:
        return fn
    return flow(fn, name=name or fn.__name__)


def build_flow(
    name: str,
    connector: SourceConnector,
    sink: SinkConnector,
    steps: Optional[List] = None,
    export: Optional[SinkConnector] = None,
) -> Callable:
    """
    Build an ETL flow from a connector, Step instances, and a sink.

    Parameters
    ----------
    name : str
        Unique name for the flow (shown in the Prefect UI).
    connector : SourceConnector
        Data source. ``connector.run(source, **kwargs)`` is the first stage.
    sink : SinkConnector
        Mandatory output sink. ``sink.run(df, destination)`` returns the path.
    steps : list of Step instances, optional
        Ordered transformation steps. Each must implement ``run(df, entity) -> DataFrame``.
    export : SinkConnector, optional
        A second sink for Gold-layer export.

    Returns
    -------
    Callable
        Flow with signature::

            flow(source, entity, destination, export_destination=None, **kwargs)
            -> Dict[str, Any]

        Keys: ``"df"``, ``"sink_output"``, ``"export_output"``.
    """
    def _read(source: str, **kwargs: Any):
        return connector.run(source, **kwargs)
    _read.__name__ = f"{name}_read"

    _t_read = _wrap_as_task(_read, name=f"{name}_read")

    def _make_step_task(step) -> Callable:
        def _step(df, entity: str):
            return step.run(df, entity)
        _step.__name__ = getattr(step, "__class__", type(step)).__name__
        _step.__qualname__ = _step.__name__
        return _wrap_as_task(_step, name=f"{name}_{_step.__name__}")

    step_tasks = [_make_step_task(step) for step in (steps or [])]

    def _sink_run(df, destination: str) -> str:
        return sink.run(df, destination)
    _sink_run.__name__ = f"{name}_sink"

    _t_sink = _wrap_as_task(_sink_run, name=f"{name}_sink")

    _t_export: Optional[Callable] = None
    if export is not None:
        def _export_run(df, destination: str) -> str:
            return export.run(df, destination)
        _export_run.__name__ = f"{name}_export"
        _t_export = _wrap_as_task(_export_run, name=f"{name}_export")

    def _flow(
        source: str,
        entity: str,
        destination: str,
        export_destination: Optional[str] = None,
        **kwargs: Any,
    ) -> Dict[str, Any]:
        df = _t_read(source, **kwargs)
        for step_task in step_tasks:
            df = step_task(df, entity)
        sink_output: str = _t_sink(df, destination)
        export_output: Optional[str] = None
        if _t_export is not None and export_destination is not None:
            export_output = _t_export(df, export_destination)
        return {"df": df, "sink_output": sink_output, "export_output": export_output}

    _flow.__name__ = name
    _flow.__qualname__ = name

    return _wrap_as_flow(_flow, name=name)
```

- [ ] **Step 3: Verify the module imports cleanly**

Run: `uv run python -c "from src.orchestration.core.builder import build_flow; print('OK')"`
Expected: `OK`

- [ ] **Step 4: Commit**

```bash
git add src/orchestration/core/__init__.py src/orchestration/core/builder.py
git commit -m "feat(orchestration): add core/builder.py calling step.run()"
```

---

## Task 6: ADR Step Lists (`src/orchestration/flows/adr/queries.py`)

**Files:**
- Create: `src/orchestration/flows/__init__.py`
- Create: `src/orchestration/flows/adr/__init__.py`
- Create: `src/orchestration/flows/adr/queries.py`

`queries.py` replaces `adr_queries.py`. Instead of `CollectionQuery` objects, it defines two step lists per collection (`silver` and `gold`) in an `ADR_STEPS` dict. Each collection also retains its `source_collection` name (the Firestore collection) since that is still needed by `_adr_bronze`.

- [ ] **Step 1: Create package markers**

Create `src/orchestration/flows/__init__.py` with empty content:

```python
```

Create `src/orchestration/flows/adr/__init__.py` with empty content:

```python
```

- [ ] **Step 2: Create `src/orchestration/flows/adr/queries.py`**

```python
"""
ADR Encoder / Jumping — step lists per Firestore collection.

``ADR_STEPS`` maps each logical collection name to:
  - ``source_collection``: the Firestore collection name to fetch from Firebase
  - ``silver``: ordered list of Step instances that transform Bronze → Silver
  - ``gold``:   ordered list of Step instances that transform Silver → Gold

Metadata columns (_layer, _validated_at, _transformed_at) are added by the
pipeline loops in etl.py, not by the steps themselves.

Source schema documented in: _reverse_engineering/adr_encoder_api_analysis.md
"""
from src.etl.steps import (
    AggSpec,
    CastSpec,
    CastStep,
    ColumnSpec,
    DerivedSpec,
    DeriveStep,
    ExplodeStep,
    SplitArraySpec,
    SplitArrayStep,
)

# ---------------------------------------------------------------------------
# encoder_sessions  (Firestore: entrenamientos, filter: dispositivo='encoder')
# ---------------------------------------------------------------------------

_ENCODER_COLS = [
    ColumnSpec("rep",         0,  "integer"),
    ColumnSpec("set_number",  1,  "integer"),
    ColumnSpec("vm",          2,  "double"),
    ColumnSpec("vmp",         3,  "double"),
    ColumnSpec("vmax",        4,  "double"),
    ColumnSpec("rom",         5,  "double"),
    ColumnSpec("one_rm",      6,  "double"),
    ColumnSpec("power",       7,  "double"),
    ColumnSpec("load",        8,  "double"),
    ColumnSpec("exercise",    9,  "string"),
    ColumnSpec("fatigue",     10, "double"),
    ColumnSpec("pct_1rm",     11, "double"),
    ColumnSpec("exercise_id", 12, "string"),
]

# ---------------------------------------------------------------------------
# jumping_sessions  (Firestore: entrenamientos, filter: dispositivo='jumping')
# ---------------------------------------------------------------------------

_JUMPING_COLS = [
    ColumnSpec("index",           0,  "integer"),
    ColumnSpec("jump_type",       1,  "string"),
    ColumnSpec("flight_time_ms",  2,  "double"),
    ColumnSpec("height_cm",       3,  "double"),
    ColumnSpec("contact_time_ms", 4,  "double"),
    ColumnSpec("rsi",             5,  "double"),
    ColumnSpec("box_height_cm",   6,  "double"),
    ColumnSpec("load",            7,  "double"),
    ColumnSpec("exercise",        8,  "string"),
    ColumnSpec("exercise_id",     9,  "string"),
]

# ---------------------------------------------------------------------------
# velocity_profiles  (Firestore: perfiles)
# ---------------------------------------------------------------------------

_VELOCITY_PROFILE_COLS = [
    ColumnSpec("test_index",  0, "integer"),
    ColumnSpec("load_kg",     1, "double"),
    ColumnSpec("velocity_ms", 2, "double"),
    ColumnSpec("pct_1rm",     3, "double"),
    ColumnSpec("power_w",     4, "double"),
]

# ---------------------------------------------------------------------------
# Registry
# ---------------------------------------------------------------------------

ADR_STEPS: dict = {
    "encoder_sessions": {
        "source_collection": "entrenamientos",
        "silver": [
            ExplodeStep(
                explode_column="data",
                columns=_ENCODER_COLS,
                filter_expr="dispositivo = 'encoder'",
            ),
        ],
        "gold": [],
    },
    "jumping_sessions": {
        "source_collection": "entrenamientos",
        "silver": [
            ExplodeStep(
                explode_column="data",
                columns=_JUMPING_COLS,
                filter_expr="dispositivo = 'jumping'",
            ),
        ],
        "gold": [],
    },
    "progress": {
        "source_collection": "progresos",
        "silver": [
            CastStep([
                CastSpec("valor1RM",        "double", "current_1rm"),
                CastSpec("antiguoValor1RM", "double", "previous_1rm"),
            ]),
            SplitArrayStep([
                SplitArraySpec(
                    source="evolucion1RM",
                    separator=",",
                    element_dtype="double",
                    alias="progression_1rm",
                ),
            ]),
        ],
        "gold": [
            DeriveStep([
                DerivedSpec("improvement",        "round(current_1rm - previous_1rm, 2)"),
                DerivedSpec("progression_points", "size(progression_1rm)"),
                DerivedSpec("first_value",        "element_at(progression_1rm, 1)"),
                DerivedSpec("latest_value",       "element_at(progression_1rm, -1)"),
            ]),
        ],
    },
    "velocity_profiles": {
        "source_collection": "perfiles",
        "silver": [
            CastStep([
                CastSpec("a",        "double", "a"),
                CastSpec("b",        "double", "b"),
                CastSpec("nuevoa",   "double", "new_a"),
                CastSpec("nuevob",   "double", "new_b"),
                CastSpec("r2",       "double", "r2"),
                CastSpec("valorvel", "double", "ref_velocity"),
                CastSpec("v100rm",   "double", "v100rm"),
            ]),
            ExplodeStep(
                explode_column="data",
                columns=_VELOCITY_PROFILE_COLS,
            ),
        ],
        "gold": [
            DeriveStep([
                DerivedSpec(
                    "profile_quality",
                    "CASE WHEN r2 >= 0.95 THEN 'good' "
                    "     WHEN r2 >= 0.85 THEN 'moderate' "
                    "     ELSE 'poor' END",
                ),
                DerivedSpec("est_1rm_kg", "round(a * v100rm + b, 2)"),
            ]),
        ],
    },
}
```

- [ ] **Step 3: Verify it imports cleanly**

Run: `uv run python -c "from src.orchestration.flows.adr.queries import ADR_STEPS; print(list(ADR_STEPS))"`
Expected: `['encoder_sessions', 'jumping_sessions', 'progress', 'velocity_profiles']`

- [ ] **Step 4: Commit**

```bash
git add src/orchestration/flows/__init__.py src/orchestration/flows/adr/__init__.py src/orchestration/flows/adr/queries.py
git commit -m "feat(orchestration): add flows/adr/queries.py with step lists replacing CollectionQuery"
```

---

## Task 7: Move and Update ADR ETL (`src/orchestration/flows/adr/etl.py`)

**Files:**
- Create: `src/orchestration/flows/adr/etl.py`

This is `src/orchestration/adr_etl.py` rewritten to:
1. Import from new locations (`core.builder`, `flows.adr.queries`).
2. Replace `apply_silver_etl(df, query)` with a step loop + metadata write.
3. Replace `apply_gold_etl(df, query)` with a step loop + metadata write.
4. Remove `apply_silver_etl` and `apply_gold_etl` imports entirely.
5. Read `source_collection` from `ADR_STEPS[collection]["source_collection"]` instead of `query.source_collection`.

- [ ] **Step 1: Create `src/orchestration/flows/adr/etl.py`**

```python
"""
ADR full ETL pipeline: Bronze → Silver → Gold.

Authenticates against the ``adr-encoder`` Firebase project, fetches every
Firestore collection listed in ``ADR_STEPS``, then promotes each through
the medallion stack.

Usage
-----
    uv run python -m src.orchestration.flows.adr.etl
    uv run python -m src.orchestration.flows.adr.etl --layer bronze
    uv run python -m src.orchestration.flows.adr.etl --layer silver
    uv run python -m src.orchestration.flows.adr.etl --layer silver gold --date 20260101
    uv run python -m src.orchestration.flows.adr.etl --collection entrenamientos
"""
from __future__ import annotations

import argparse
import os
from datetime import datetime
from typing import Any, Callable, Dict, List, Optional

import pyspark.sql.functions as sf
from dotenv import load_dotenv
from loguru import logger

load_dotenv()

try:
    from ...core.builder import _wrap_as_task, _wrap_as_flow
    from .queries import ADR_STEPS
    from ....connectors.sources.firebase import FirebaseConnector
    from ....connectors.sinks.delta import DeltaSink
    from ....connectors.sinks.json import JSONSink
    from ....utils.config import config
    from ....utils.io import load_config
except Exception:
    from src.orchestration.core.builder import _wrap_as_task, _wrap_as_flow  # type: ignore
    from src.orchestration.flows.adr.queries import ADR_STEPS               # type: ignore
    from src.connectors.sources.firebase import FirebaseConnector            # type: ignore
    from src.connectors.sinks.delta import DeltaSink                        # type: ignore
    from src.connectors.sinks.json import JSONSink                          # type: ignore
    from src.utils.config import config                                      # type: ignore
    from src.utils.io import load_config                                     # type: ignore


ALL_LAYERS = ("bronze", "silver", "gold")

BRONZE_BATCH_SIZE = 5000


def _bronze_dir() -> str:
    return load_config("configs/config.yaml")["paths"]["bronze"]


def _entity_dir(collection: str) -> str:
    return os.path.join(_bronze_dir(), "adr", collection)


def _read_bronze(collection: str, date: Optional[str] = None):
    entity_dir = _entity_dir(collection)

    if date:
        partition = os.path.join(entity_dir, f"partition={date}")
    else:
        if not os.path.isdir(entity_dir):
            raise FileNotFoundError(f"No bronze data for '{collection}' at {entity_dir}")
        partitions = sorted(
            [d for d in os.listdir(entity_dir) if d.startswith("partition=")],
            reverse=True,
        )
        if not partitions:
            raise FileNotFoundError(f"No bronze partitions found in {entity_dir}")
        partition = os.path.join(entity_dir, partitions[0])
        logger.info(f"[{collection}] Reading latest bronze partition: {partitions[0]}")

    files = [
        os.path.join(partition, f)
        for f in os.listdir(partition)
        if f.endswith(".jsonl")
    ]
    if not files:
        raise FileNotFoundError(f"No bronze files for '{collection}' in {partition}")

    return config.get_spark().read.json(files)


# ---------------------------------------------------------------------------
# Layer functions
# ---------------------------------------------------------------------------

def _adr_bronze(collection: str, user: str, password: str) -> str:
    source_collection = ADR_STEPS[collection]["source_collection"]
    connector = FirebaseConnector(user=user, password=password, project="adr")
    records = connector.run(source_collection)

    now = datetime.now()
    records = [
        {
            **record,
            "_layer": "bronze",
            "_ingest_timestamp": now.isoformat(),
            "_source": "adr_firebase",
        }
        for record in records
    ]

    partition_date = now.strftime("%Y%m%d")
    time_suffix = now.strftime("%H%M%S")
    sink = JSONSink()
    batches = [records[i: i + BRONZE_BATCH_SIZE] for i in range(0, max(len(records), 1), BRONZE_BATCH_SIZE)]
    partition_dir = None

    for batch_index, batch in enumerate(batches):
        dest = os.path.join(
            _entity_dir(collection),
            f"{time_suffix}_part{batch_index:04d}.jsonl",
        )
        path = sink.run(batch, dest, partitions={"partition": partition_date})
        if partition_dir is None:
            partition_dir = os.path.dirname(path)

    logger.info(f"[{collection}] bronze: {len(records)} records → {len(batches)} file(s) in {partition_dir}")
    return partition_dir


def _adr_silver(collection: str, date: Optional[str] = None) -> Any:
    silver_steps = ADR_STEPS[collection]["silver"]
    df = _read_bronze(collection, date)
    if df.isEmpty():
        logger.warning(f"[{collection}] Bronze is empty — skipping Silver.")
        return df
    for step in silver_steps:
        df = step.run(df, collection)
    ts = datetime.now().isoformat()
    df = df.withColumn("_layer", sf.lit("silver")) \
           .withColumn("_validated_at", sf.lit(ts))
    DeltaSink().run(df, table=f"silver.adr_{collection}", mode="overwrite")
    logger.info(f"[{collection}] Silver: {df.count()} rows")
    return df


def _adr_gold(df, collection: str) -> Any:
    gold_steps = ADR_STEPS[collection]["gold"]
    if df.isEmpty():
        logger.warning(f"[{collection}] Silver is empty — skipping Gold.")
        return df
    for step in gold_steps:
        df = step.run(df, collection)
    ts = datetime.now().isoformat()
    df = df.withColumn("_layer", sf.lit("gold")) \
           .withColumn("_transformed_at", sf.lit(ts))
    DeltaSink().run(df, table=f"gold.adr_{collection}", mode="overwrite")
    logger.info(f"[{collection}] Gold: {df.count()} rows")
    return df


_t_bronze = _wrap_as_task(_adr_bronze, name="adr_bronze")
_t_silver = _wrap_as_task(_adr_silver, name="adr_silver")
_t_gold   = _wrap_as_task(_adr_gold,   name="adr_gold")


# ---------------------------------------------------------------------------
# Pipeline
# ---------------------------------------------------------------------------

def _adr_pipeline(
    collections: Optional[List[str]] = None,
    user: Optional[str] = None,
    password: Optional[str] = None,
    layers: Optional[List[str]] = None,
    date: Optional[str] = None,
    export: bool = False,
) -> Dict[str, Dict[str, Any]]:
    _user        = user     or os.environ.get("adr_user", "")
    _password    = password or os.environ.get("adr_password", "")
    _collections = collections or list(ADR_STEPS)
    _layers      = set(layers or ALL_LAYERS)

    results: Dict[str, Dict[str, Any]] = {}

    for collection in _collections:
        bronze_path = silver_df = gold_df = None

        if "bronze" in _layers:
            bronze_path = _t_bronze(collection, _user, _password)

        if "silver" in _layers:
            silver_df = _t_silver(collection, date)

        if "gold" in _layers:
            source = silver_df if silver_df is not None else config.get_spark().table(f"silver.adr_{collection}")
            gold_df = _t_gold(source, collection)

        if export and gold_df is not None and not gold_df.isEmpty():
            gold_path = load_config("configs/config.yaml")["paths"]["gold"]
            dest = os.path.join(gold_path, "adr", collection, f"{collection}_final")
            JSONSink().run(gold_df, dest)
            logger.info(f"[{collection}] exported Gold to JSON: {dest}")

        results[collection] = {
            "bronze": bronze_path,
            "silver": silver_df,
            "gold":   gold_df,
        }
        logger.info(f"[{collection}] layers {sorted(_layers)} complete")

    return results


_adr_pipeline.__name__ = "adr_pipeline"
_adr_pipeline.__qualname__ = "adr_pipeline"

adr_etl_flow: Callable = _wrap_as_flow(_adr_pipeline, name="adr_pipeline")


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    parser = argparse.ArgumentParser(prog="adr_etl", description="ADR medallion pipeline")
    parser.add_argument(
        "--layer", dest="layers", nargs="+", choices=list(ALL_LAYERS),
        default=None, metavar="LAYER",
        help="Layers to run (bronze silver gold). Defaults to all three.",
    )
    parser.add_argument(
        "--collection", dest="collections", nargs="+",
        choices=list(ADR_STEPS), default=None, metavar="COLLECTION",
        help="Collections to process. Defaults to all.",
    )
    parser.add_argument("--date", default=None)
    parser.add_argument("--user", default=None)
    parser.add_argument("--password", default=None)
    parser.add_argument("--export", action="store_true", default=False)
    args = parser.parse_args()

    adr_etl_flow(
        collections=args.collections,
        layers=args.layers,
        date=args.date,
        user=args.user,
        password=args.password,
        export=args.export,
    )
```

- [ ] **Step 2: Verify the module imports cleanly**

Run: `uv run python -c "from src.orchestration.flows.adr.etl import adr_etl_flow; print('OK')"`
Expected: `OK`

- [ ] **Step 3: Commit**

```bash
git add src/orchestration/flows/adr/etl.py
git commit -m "feat(orchestration): add flows/adr/etl.py using step lists from queries.py"
```

---

## Task 8: Move Athletics ETL (`src/orchestration/flows/athletics_etl.py`)

**Files:**
- Create: `src/orchestration/flows/athletics_etl.py`

Now uses `DataValidator()` and `DataTransformer()` instances (Step objects) instead of the `validate_data` / `transform_data` plain functions.

- [ ] **Step 1: Create `src/orchestration/flows/athletics_etl.py`**

```python
"""
Standard athletics ETL flow (Bronze-free path): CSV → validate → transform → Gold.
"""
from __future__ import annotations

from typing import Callable

try:
    from ..core.builder import build_flow
    from ...connectors import get_connector, get_sink
    from ...etl.validate import DataValidator
    from ...etl.transform import DataTransformer
except Exception:
    from src.orchestration.core.builder import build_flow  # type: ignore
    from src.connectors import get_connector, get_sink     # type: ignore
    from src.etl.validate import DataValidator             # type: ignore
    from src.etl.transform import DataTransformer          # type: ignore


etl_flow: Callable = build_flow(
    name="athletics_etl",
    connector=get_connector("csv"),
    sink=get_sink("csv"),
    steps=[DataValidator(), DataTransformer()],
)
"""
Reads from CSV, validates, transforms, and writes Gold-layer output.
Use the CLI ``run`` subcommand for the full Bronze-layer write via ingest_data.
"""
```

- [ ] **Step 2: Verify it imports cleanly**

Run: `uv run python -c "from src.orchestration.flows.athletics_etl import etl_flow; print('OK')"`
Expected: `OK`

- [ ] **Step 3: Commit**

```bash
git add src/orchestration/flows/athletics_etl.py
git commit -m "feat(orchestration): add flows/athletics_etl.py using Step instances"
```

---

## Task 9: Update `flows.py` (CLI entry point)

**Files:**
- Modify: `src/orchestration/flows.py`

Import paths change to new sub-package locations. `_run_pipeline` no longer unpacks a tuple from `validate_data` (it now returns a plain DataFrame). The `validation_report` key is removed from the return dict (the report is already logged inside `DataValidator.run`).

- [ ] **Step 1: Replace `src/orchestration/flows.py`**

```python
"""
CLI entry point for the athletics pipeline orchestration.

Flow catalog
------------
    athletics_etl   src/orchestration/flows/athletics_etl.py
    adr_etl         src/orchestration/flows/adr/etl.py

Usage
-----
    uv run python -m src.orchestration.flows run     --entity athletes
    uv run python -m src.orchestration.flows prefect --entity athletes
    uv run python -m src.orchestration.flows adr
    uv run python -m src.orchestration.flows adr --collections training_sessions progress
"""
from __future__ import annotations

import argparse
from typing import Dict, Any, Optional

try:
    from .core.builder import PREFECT_AVAILABLE, PREFECT_VERSION
    from .flows.athletics_etl import etl_flow
    from .flows.adr.etl import adr_etl_flow
    from ..etl.ingest import ingest_data
    from ..etl.validate import validate_data
    from ..etl.transform import transform_data
    from ..etl.export import export_data
    from ..connectors.sinks.delta import DeltaSink
except Exception:
    from src.orchestration.core.builder import PREFECT_AVAILABLE, PREFECT_VERSION  # type: ignore
    from src.orchestration.flows.athletics_etl import etl_flow                    # type: ignore
    from src.orchestration.flows.adr.etl import adr_etl_flow                      # type: ignore
    from src.etl.ingest import ingest_data                                         # type: ignore
    from src.etl.validate import validate_data                                     # type: ignore
    from src.etl.transform import transform_data                                   # type: ignore
    from src.etl.export import export_data                                         # type: ignore
    from src.connectors.sinks.delta import DeltaSink                               # type: ignore


def _run_pipeline(entity: str, source: Optional[str] = None, export_name: Optional[str] = None, export: bool = False) -> Dict[str, Any]:
    """Run the ETL pipeline sequentially (ingest -> validate -> transform -> export).

    Writes Silver and Gold layers as Delta named tables.
    Flat-file export (CSV/Excel/JSON) only runs when export=True.
    """
    print(f"Running pipeline for entity={entity} source={source}")

    if source is None:
        source = f"data/sample/{entity}_sample.csv"

    df_bronze = ingest_data(source, entity)

    df_silver = validate_data(df_bronze, entity)
    sink = DeltaSink()
    sink.run(df_silver, table=f"silver.{entity}")

    df_gold = transform_data(df_silver, entity)
    sink.run(df_gold, table=f"gold.{entity}")

    exported = {}
    if export:
        if export_name is None:
            export_name = f"{entity}_final"
        exported = export_data(df_gold, export_name)

    return {
        "entity": entity,
        "source": source,
        "exported": exported,
    }


def main(argv: Optional[list[str]] = None) -> int:
    parser = argparse.ArgumentParser(prog="flows")
    sub = parser.add_subparsers(dest="cmd", required=False)

    run_parser = sub.add_parser("run", help="Run pipeline directly without Prefect")
    run_parser.add_argument("--entity", default="athletes")
    run_parser.add_argument("--source", default=None)
    run_parser.add_argument("--export-name", default=None)
    run_parser.add_argument("--export", action="store_true", default=False,
                            help="Export Gold layer to CSV/Excel/JSON after writing Delta tables.")

    pref_parser = sub.add_parser("prefect", help="Run athletics_etl flow via Prefect (if installed)")
    pref_parser.add_argument("--entity", default="athletes")
    pref_parser.add_argument("--source", default=None)
    pref_parser.add_argument("--export-name", default=None)

    adr_parser = sub.add_parser("adr", help="Extract raw ADR (Firebase) data to Bronze layer")
    adr_parser.add_argument("--collections", nargs="+", default=None)
    adr_parser.add_argument("--user", default=None)
    adr_parser.add_argument("--password", default=None)
    adr_parser.add_argument("--export", action="store_true", default=False)

    args = parser.parse_args(argv)

    if args.cmd == "adr":
        if not PREFECT_AVAILABLE:
            print("Prefect is not installed in this environment. Install it with: uv pip install prefect")
            return 2
        print(f"Prefect detected (version={PREFECT_VERSION}). Running ADR bronze ingest flow...")
        result = adr_etl_flow(
            collections=args.collections,
            user=args.user,
            password=args.password,
            export=args.export,
        )
        summary = {}
        for col, layers in result.items():
            summary[col] = {}
            for layer, value in layers.items():
                if value is None:
                    summary[col][layer] = "skipped"
                elif hasattr(value, "isEmpty"):
                    summary[col][layer] = "skipped" if value.isEmpty() else f"{value.count()} rows"
                else:
                    summary[col][layer] = str(value)
        print("ADR ingest complete:", summary)
        return 0

    if args.cmd == "prefect":
        if not PREFECT_AVAILABLE:
            print("Prefect is not installed in this environment. Install it with: uv pip install prefect")
            return 2
        print(f"Prefect detected (version={PREFECT_VERSION}). Running flow via Prefect...")
        source = args.source or f"data/sample/{args.entity}_sample.csv"
        export_name = args.export_name or f"{args.entity}_final"
        etl_flow(
            source=source,
            entity=args.entity,
            destination=f"data/gold/{export_name}",
        )
        return 0

    print("Running pipeline directly (no Prefect orchestration)")
    result = _run_pipeline(args.entity, args.source, args.export_name, export=args.export)
    print("Pipeline result:\n", result)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
```

- [ ] **Step 2: Update the test for `_run_pipeline` that checks the validation key**

In `tests/test_etl.py`, the `test_run_pipeline_does_not_export_by_default` and `test_run_pipeline_exports_when_requested` tests mock `flows_module.export_data`. The return dict no longer has a `"validation"` key. Verify none of the four `TestRunPipeline` tests assert on `result["validation"]` — they don't, so no test changes are needed here.

- [ ] **Step 3: Run the full test suite**

Run: `uv run pytest tests/test_etl.py -v`
Expected: All tests PASS

- [ ] **Step 4: Commit**

```bash
git add src/orchestration/flows.py
git commit -m "feat(orchestration): update flows.py imports to core/ and flows/ sub-packages"
```

---

## Task 10: Delete Old Files

**Files:**
- Delete: `src/orchestration/query.py`
- Delete: `src/orchestration/adr_queries.py`
- Delete: `src/orchestration/adr_etl.py`
- Delete: `src/orchestration/athletics_etl.py`
- Delete: `src/orchestration/builder.py`

- [ ] **Step 1: Remove the old orchestration files**

Run: `git rm src/orchestration/query.py`
Run: `git rm src/orchestration/adr_queries.py`
Run: `git rm src/orchestration/adr_etl.py`
Run: `git rm src/orchestration/athletics_etl.py`
Run: `git rm src/orchestration/builder.py`

- [ ] **Step 2: Verify no remaining imports reference the deleted paths**

Run: `uv run python -c "import src.orchestration.flows; print('OK')"`
Expected: `OK`

Run: `uv run pytest tests/ -v`
Expected: All tests PASS

- [ ] **Step 3: Commit**

```bash
git commit -m "refactor(orchestration): delete query.py, adr_etl.py, adr_queries.py, athletics_etl.py, builder.py"
```

---

## Task 11: Final Verification

- [ ] **Step 1: Run full test suite including new step tests**

Run: `uv run pytest tests/ -v`
Expected: All tests PASS, no import errors

- [ ] **Step 2: Verify the CLI entry point**

Run: `uv run python -m src.orchestration.flows --help`
Expected: Prints usage with `run`, `prefect`, `adr` subcommands

- [ ] **Step 3: Verify the `src/etl` package exports are intact**

Run: `uv run python -c "from src.etl import validate_data, transform_data, ingest_data, export_data; print('OK')"`
Expected: `OK`

- [ ] **Step 4: Commit (if any final fixups were needed)**

```bash
git add -p
git commit -m "fix: final import and API fixups after restructure"
```

---

## Self-Review

**Spec coverage check:**

| Spec requirement | Task |
|---|---|
| `Step` protocol in `src/etl/base.py` | Task 1 |
| Spec dataclasses + step classes in `src/etl/steps.py` | Task 2 |
| `DataValidator.run()` + `validate_data` returns `DataFrame` | Task 3 |
| `DataTransformer.run()` | Task 4 |
| `orchestration/core/builder.py` calling `step.run()` | Task 5 |
| `orchestration/flows/adr/queries.py` with step lists | Task 6 |
| `orchestration/flows/adr/etl.py` | Task 7 |
| `orchestration/flows/athletics_etl.py` | Task 8 |
| `flows.py` imports updated | Task 9 |
| Old files deleted | Task 10 |
| `ingest.py` and `export.py` unchanged | N/A (not touched) |
| `connectors/` unchanged | N/A (not touched) |

**Type consistency check:**
- `CastSpec`, `SplitArraySpec`, `ColumnSpec`, `AggSpec`, `DerivedSpec` are defined once in `steps.py` and imported by `queries.py` — no duplication.
- `_spark_type()` helper is defined only in `steps.py`, used only there.
- `ADR_STEPS` (Task 6) reads `source_collection` key; `_adr_bronze` (Task 7) reads `ADR_STEPS[collection]["source_collection"]` — consistent.
- `build_flow` in Task 5 calls `step.run(df, entity)` — consistent with `DataValidator.run` (Task 3), `DataTransformer.run` (Task 4), and all step classes (Task 2).
- `validate_data` returns `DataFrame` (Task 3); `_run_pipeline` in Task 9 assigns `df_silver = validate_data(...)` — consistent.

**Placeholder scan:** No TBDs, TODOs, or "similar to" references found.

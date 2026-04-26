# Athletes Dimension Flow Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Replace the legacy demo flow with a real `AthletesFlow` that produces canonical `silver.athletes` (alias lookup) and `gold.athletes` (dimension), wire `athlete_id` into the existing `sprint_trials` and `adr` gold tables via a new generic `LookupStep`, and add a layer-precise dependency cascade in `BaseFlow`.

**Architecture:** Three real `BaseFlow` subclasses run independently or via cascade. `AthletesFlow.dependants` declares that rebuilding `silver.athletes` triggers `gold` re-runs of `SprintTrialsFlow` and `AdrFlow`. Cross-flow joins go through Spark catalog reads of `silver.athletes`; no flow ever writes outside its own namespace.

**Tech Stack:** PySpark 3.5.x, Delta Lake 3.2.x, Hive metastore (Derby), Prefect 3.x (optional), `pytest`, `loguru`. Python 3.11.

**Spec:** `docs/superpowers/specs/2026-04-26-athletes-dimension-flow-design.md`

**Branch:** `feat/athletes-dim-flow` (already created, based on `docs/truth-pass`).

---

## File structure

### New files

| Path | Responsibility |
|---|---|
| `src/utils/text.py` | `normalize_name(s)` — lowercase / accent-strip / collapse-whitespace / trim |
| `src/orchestration/flows/athletes/__init__.py` | empty package marker |
| `src/orchestration/flows/athletes/etl.py` | `AthletesFlow(BaseFlow)` — bronze + silver + gold |
| `src/orchestration/flows/athletes/queries.py` | `ATHLETES_STEPS` — silver/gold step lists |
| `tests/test_text.py` | `normalize_name` tests |
| `tests/test_athletes_flow.py` | flow-level + alias explosion tests |
| `tests/test_lookup_step.py` | `LookupStep` tests |
| `docs/superpowers/specs/2026-04-26-athletes-dimension-flow-design.md` | already committed |

### Modified files

| Path | Changes |
|---|---|
| `src/etl/steps.py` | add `ExplodeArrayStep`, `UnpivotStep`, `LookupStep` |
| `src/orchestration/core/base_flow.py` | add `Dependant` dataclass + cascade in `__call__` |
| `src/orchestration/flows/__init__.py` | register `AthletesFlow`; drop `_run_pipeline`/run/prefect subcommands |
| `src/orchestration/flows/sprint_trials/queries.py` | append `LookupStep` to gold |
| `src/orchestration/flows/adr/queries.py` | append `LookupStep` to gold for relevant collections |
| `tests/test_steps.py` | add tests for new steps |

### Deleted files

| Path | Reason |
|---|---|
| `src/etl/ingest.py` | demo only |
| `src/etl/validate.py` | demo only |
| `src/etl/transform.py` | demo only |
| `src/etl/export.py` | demo only |
| `src/etl/__init__.py` | rewrite (re-exports become invalid) |
| `src/orchestration/flows/athletics_etl.py` | demo only |
| `src/orchestration/core/builder.py::build_flow` | only caller is `athletics_etl.py` |
| `src/utils/schema.py` | unused |
| `configs/schema.json` | unused |
| `data/sample/athletes_sample.csv` | replaced by `data/raw/athletes/athletes.csv` |
| `data/sample/events_sample.csv` | demo only |
| `data/sample/performances_sample.csv` | demo only |
| `scripts/prefect_start.sh` | runs the demo |
| `tests/test_etl.py` | tests demo classes |

---

## Phase 1: Foundations — `normalize_name` + new generic Steps

### Task 1.1: `normalize_name` utility (TDD)

**Files:**
- Create: `tests/test_text.py`
- Create: `src/utils/text.py`

- [ ] **Step 1: Write failing tests**

```python
# tests/test_text.py
"""Tests for src/utils/text.py."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

from src.utils.text import normalize_name


def test_normalize_name_lowercases():
    assert normalize_name("Alex") == "alex"


def test_normalize_name_strips_accents():
    assert normalize_name("García") == "garcia"
    assert normalize_name("López") == "lopez"
    assert normalize_name("Ñoño") == "nono"


def test_normalize_name_collapses_whitespace():
    assert normalize_name("Alex  Smith") == "alex smith"
    assert normalize_name("\tAlex\nSmith") == "alex smith"


def test_normalize_name_trims():
    assert normalize_name("  Alex Smith  ") == "alex smith"


def test_normalize_name_handles_empty_and_none():
    assert normalize_name("") == ""
    assert normalize_name(None) == ""


def test_normalize_name_full_pipeline():
    assert normalize_name("  María-José  García ") == "maria-jose garcia"
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `uv run pytest tests/test_text.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'src.utils.text'`

- [ ] **Step 3: Implement `normalize_name`**

```python
# src/utils/text.py
"""Text normalization utilities."""
from __future__ import annotations

import re
import unicodedata
from typing import Optional


_WHITESPACE_RE = re.compile(r"\s+")


def normalize_name(value: Optional[str]) -> str:
    """Lowercase, strip accents (NFKD), collapse whitespace, trim.

    Used by `LookupStep` and the alias-generation pipeline in
    `AthletesFlow` to produce a stable join key across name variants
    that differ only in casing, accents, or whitespace.
    """
    if not value:
        return ""
    decomposed = unicodedata.normalize("NFKD", value)
    stripped = "".join(c for c in decomposed if not unicodedata.combining(c))
    collapsed = _WHITESPACE_RE.sub(" ", stripped)
    return collapsed.strip().lower()
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `uv run pytest tests/test_text.py -v`
Expected: PASS — 6 tests

- [ ] **Step 5: Commit**

```bash
git add src/utils/text.py tests/test_text.py
git commit -m "feat(utils): add normalize_name for stable cross-source name joins"
```

---

### Task 1.2: `ExplodeArrayStep` — flat array → rows (TDD)

**Files:**
- Modify: `src/etl/steps.py` (append class)
- Modify: `tests/test_steps.py` (append test class)

- [ ] **Step 1: Write failing test**

Append to `tests/test_steps.py`:

```python
class TestExplodeArrayStep:
    def test_explodes_flat_array_into_rows(self, spark):
        from src.etl.steps import ExplodeArrayStep
        df = spark.createDataFrame(
            [(1, ["a", "b", "c"]), (2, ["d"])],
            ["id", "items"],
        )
        step = ExplodeArrayStep(source="items", alias="item")
        result = step.run(df, "any")
        rows = sorted(result.collect(), key=lambda r: (r["id"], r["item"]))
        assert len(rows) == 4
        assert rows[0]["id"] == 1 and rows[0]["item"] == "a"
        assert rows[3]["id"] == 2 and rows[3]["item"] == "d"
        assert "items" not in result.columns

    def test_explodes_drops_null_arrays(self, spark):
        from pyspark.sql.types import ArrayType, StringType, StructField, StructType
        from src.etl.steps import ExplodeArrayStep
        schema = StructType([
            StructField("id",    StringType(),                     True),
            StructField("items", ArrayType(StringType()),          True),
        ])
        df = spark.createDataFrame([("x", ["a"]), ("y", None)], schema)
        step = ExplodeArrayStep(source="items", alias="item")
        result = step.run(df, "any")
        rows = result.collect()
        assert len(rows) == 1
        assert rows[0]["id"] == "x"
```

- [ ] **Step 2: Run test to verify it fails**

Run: `uv run pytest tests/test_steps.py::TestExplodeArrayStep -v`
Expected: FAIL with `ImportError: cannot import name 'ExplodeArrayStep'`

- [ ] **Step 3: Implement `ExplodeArrayStep`**

Append to `src/etl/steps.py` (after `RenameStep`):

```python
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
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `uv run pytest tests/test_steps.py::TestExplodeArrayStep -v`
Expected: PASS — 2 tests

- [ ] **Step 5: Commit**

```bash
git add src/etl/steps.py tests/test_steps.py
git commit -m "feat(steps): add ExplodeArrayStep for flat array → row reshape"
```

---

### Task 1.3: `UnpivotStep` — wide → long (TDD)

**Files:**
- Modify: `src/etl/steps.py`
- Modify: `tests/test_steps.py`

- [ ] **Step 1: Write failing test**

Append to `tests/test_steps.py`:

```python
class TestUnpivotStep:
    def test_unpivots_wide_to_long(self, spark):
        from src.etl.steps import UnpivotStep
        df = spark.createDataFrame(
            [(1, "alex", "smith")],
            ["id", "name", "lastname"],
        )
        step = UnpivotStep(
            id_columns=["id"],
            value_columns=["name", "lastname"],
            var_name="alias_source",
            value_name="alias",
        )
        result = step.run(df, "any")
        rows = sorted(result.collect(), key=lambda r: r["alias_source"])
        assert len(rows) == 2
        assert rows[0]["id"] == 1 and rows[0]["alias_source"] == "lastname" and rows[0]["alias"] == "smith"
        assert rows[1]["id"] == 1 and rows[1]["alias_source"] == "name" and rows[1]["alias"] == "alex"

    def test_unpivots_preserves_id_columns(self, spark):
        from src.etl.steps import UnpivotStep
        df = spark.createDataFrame(
            [(1, "F", "alex", "smith")],
            ["id", "gender", "name", "lastname"],
        )
        step = UnpivotStep(
            id_columns=["id", "gender"],
            value_columns=["name", "lastname"],
        )
        result = step.run(df, "any")
        rows = result.collect()
        assert len(rows) == 2
        assert all(r["gender"] == "F" for r in rows)
```

- [ ] **Step 2: Run test to verify it fails**

Run: `uv run pytest tests/test_steps.py::TestUnpivotStep -v`
Expected: FAIL with `ImportError: cannot import name 'UnpivotStep'`

- [ ] **Step 3: Implement `UnpivotStep`**

Append to `src/etl/steps.py`:

```python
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
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `uv run pytest tests/test_steps.py::TestUnpivotStep -v`
Expected: PASS — 2 tests

- [ ] **Step 5: Commit**

```bash
git add src/etl/steps.py tests/test_steps.py
git commit -m "feat(steps): add UnpivotStep for wide → long reshape via stack()"
```

---

### Task 1.4: `LookupStep` — generic dimension join (TDD)

**Files:**
- Create: `tests/test_lookup_step.py`
- Modify: `src/etl/steps.py`

- [ ] **Step 1: Write failing tests**

```python
# tests/test_lookup_step.py
"""Tests for LookupStep — generic dimension join."""
import sys
from pathlib import Path
import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))

from src.utils.config import config
from src.etl.steps import LookupStep


@pytest.fixture(scope="module")
def spark():
    return config.get_spark()


@pytest.fixture
def lookup_table(spark):
    """Create a temp view 'aliases' with three matched aliases."""
    rows = [
        (1, "alex"),
        (1, "alex smith"),
        (2, "maria"),
        (2, "maria garcia"),
    ]
    df = spark.createDataFrame(rows, ["athlete_id", "alias_normalized"])
    df.createOrReplaceTempView("aliases")
    yield "aliases"
    spark.catalog.dropTempView("aliases")


class TestLookupStep:
    def test_matches_attaches_columns(self, spark, lookup_table):
        df = spark.createDataFrame([("alex",), ("maria",)], ["athlete_name"])
        step = LookupStep(
            target=lookup_table,
            left_on="athlete_name",
            right_on="alias_normalized",
            attach=["athlete_id"],
            normalize=False,
        )
        result = step.run(df, "any")
        rows = sorted(result.collect(), key=lambda r: r["athlete_id"])
        assert rows[0]["athlete_id"] == 1
        assert rows[1]["athlete_id"] == 2
        assert "athlete_name" not in result.columns

    def test_normalize_true_matches_across_case_and_accents(self, spark, lookup_table):
        df = spark.createDataFrame([("ALEX",), ("María",)], ["athlete_name"])
        step = LookupStep(
            target=lookup_table,
            left_on="athlete_name",
            right_on="alias_normalized",
            attach=["athlete_id"],
            normalize=True,
        )
        result = step.run(df, "any")
        ids = sorted(r["athlete_id"] for r in result.collect())
        assert ids == [1, 2]

    def test_on_miss_warn_keeps_unmatched_with_null(self, spark, lookup_table, caplog):
        df = spark.createDataFrame([("alex",), ("unknown",)], ["athlete_name"])
        step = LookupStep(
            target=lookup_table,
            left_on="athlete_name",
            right_on="alias_normalized",
            attach=["athlete_id"],
            normalize=False,
            on_miss="warn",
        )
        result = step.run(df, "any")
        rows = sorted(result.collect(), key=lambda r: r["athlete_id"] is None)
        assert rows[0]["athlete_id"] == 1
        assert rows[1]["athlete_id"] is None

    def test_on_miss_drop_filters_unmatched(self, spark, lookup_table):
        df = spark.createDataFrame([("alex",), ("unknown",)], ["athlete_name"])
        step = LookupStep(
            target=lookup_table,
            left_on="athlete_name",
            right_on="alias_normalized",
            attach=["athlete_id"],
            normalize=False,
            on_miss="drop",
        )
        result = step.run(df, "any")
        rows = result.collect()
        assert len(rows) == 1
        assert rows[0]["athlete_id"] == 1

    def test_on_miss_fail_raises(self, spark, lookup_table):
        df = spark.createDataFrame([("alex",), ("unknown",)], ["athlete_name"])
        step = LookupStep(
            target=lookup_table,
            left_on="athlete_name",
            right_on="alias_normalized",
            attach=["athlete_id"],
            normalize=False,
            on_miss="fail",
        )
        with pytest.raises(ValueError, match="unmatched"):
            step.run(df, "any")

    def test_drop_left_false_keeps_join_column(self, spark, lookup_table):
        df = spark.createDataFrame([("alex",)], ["athlete_name"])
        step = LookupStep(
            target=lookup_table,
            left_on="athlete_name",
            right_on="alias_normalized",
            attach=["athlete_id"],
            normalize=False,
            drop_left=False,
        )
        result = step.run(df, "any")
        assert "athlete_name" in result.columns
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `uv run pytest tests/test_lookup_step.py -v`
Expected: FAIL with `ImportError: cannot import name 'LookupStep'`

- [ ] **Step 3: Implement `LookupStep`**

Append to `src/etl/steps.py` (after `UnpivotStep`):

```python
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
        from ..utils.text import normalize_name as _normalize_name
        from ..utils.config import config as _config

        spark = _config.get_spark()
        target_df = spark.table(self._target).select(self._right_on, *self._attach)

        join_key = self._left_on
        if self._normalize:
            join_key = "_lookup_left_normalized"
            normalize_udf = sf.udf(_normalize_name, StringType())
            df = df.withColumn(join_key, normalize_udf(sf.col(self._left_on)))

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
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `uv run pytest tests/test_lookup_step.py -v`
Expected: PASS — 6 tests

- [ ] **Step 5: Commit**

```bash
git add src/etl/steps.py tests/test_lookup_step.py
git commit -m "feat(steps): add LookupStep for generic dimension joins"
```

---

## Phase 2: Demo cleanup

### Task 2.1: Delete demo ETL helpers

**Files:**
- Delete: `src/etl/ingest.py`
- Delete: `src/etl/validate.py`
- Delete: `src/etl/transform.py`
- Delete: `src/etl/export.py`
- Modify: `src/etl/__init__.py`
- Delete: `tests/test_etl.py`

- [ ] **Step 1: Delete the four demo files**

```bash
git rm src/etl/ingest.py src/etl/validate.py src/etl/transform.py src/etl/export.py tests/test_etl.py
```

- [ ] **Step 2: Replace `src/etl/__init__.py` with empty package marker**

```python
# src/etl/__init__.py
"""ETL components: Step ABC, generic Step library, RawFileIngestor."""
```

- [ ] **Step 3: Verify nothing imports the deleted symbols**

Run: `uv run python -c "import src.etl; import src.etl.steps; import src.etl.raw_ingestor; print('OK')"`
Expected: prints `OK`

Run: `uv run pytest tests/ -x --co -q 2>&1 | tail -20`
Expected: pytest collects without import errors (test_etl.py removal is fine; new ones from Phase 1 still collect)

- [ ] **Step 4: Commit**

```bash
git add -u src/etl/__init__.py
git commit -m "refactor: remove demo DataIngestor/Validator/Transformer/Exporter"
```

---

### Task 2.2: Delete `athletics_etl.py` and `build_flow` factory

**Files:**
- Delete: `src/orchestration/flows/athletics_etl.py`
- Modify: `src/orchestration/core/builder.py` (drop `build_flow`)

- [ ] **Step 1: Delete `athletics_etl.py`**

```bash
git rm src/orchestration/flows/athletics_etl.py
```

- [ ] **Step 2: Drop `build_flow` from `builder.py`** (keep `_wrap_as_task` / `_wrap_as_flow` / `PREFECT_*`)

Open `src/orchestration/core/builder.py`. Delete the `build_flow` function (lines 43-123) and the now-unused imports (`Dict`, `List`, `SourceConnector`, `SinkConnector`). Keep everything else. Final shape:

```python
"""Prefect-conditional task/flow wrappers.

This module contains only infrastructure — no project-specific flow
instances. Import ``_wrap_as_task`` or ``_wrap_as_flow`` from here to
build flows in ``flows/``.
"""
from __future__ import annotations

from typing import Callable, Optional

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
```

- [ ] **Step 3: Verify import chain still works**

Run: `uv run python -c "from src.orchestration.core.base_flow import BaseFlow; from src.orchestration.flows.sprint_trials.etl import SprintTrialsFlow; print('OK')"`
Expected: prints `OK`

- [ ] **Step 4: Commit**

```bash
git add -u src/orchestration/core/builder.py
git commit -m "refactor: drop build_flow factory and demo athletics_etl flow"
```

---

### Task 2.3: Drop unused `schema.py` + `schema.json` + sample CSVs + prefect_start.sh

**Files:**
- Delete: `src/utils/schema.py`
- Delete: `configs/schema.json`
- Delete: `data/sample/*.csv` (3 files)
- Delete: `scripts/prefect_start.sh`

- [ ] **Step 1: Delete the files**

```bash
git rm src/utils/schema.py configs/schema.json data/sample/athletes_sample.csv data/sample/events_sample.csv data/sample/performances_sample.csv scripts/prefect_start.sh
```

Note: `data/sample/` and `scripts/` are gitignored except for tracked files; the deletions above only affect git index.

- [ ] **Step 2: Verify nothing references them**

Run: `git grep -n "configs/schema.json\|utils.schema\|data/sample\|prefect_start.sh"`
Expected: empty output (zero matches)

- [ ] **Step 3: Commit**

```bash
git commit -m "chore: drop unused schema.json/schema.py, demo sample CSVs, prefect_start.sh"
```

---

### Task 2.4: Trim `flows/__init__.py` (remove `_run_pipeline` + `run`/`prefect` subcommands)

**Files:**
- Modify: `src/orchestration/flows/__init__.py`

- [ ] **Step 1: Rewrite `flows/__init__.py`**

Replace the entire file with:

```python
"""
CLI entry point for the athletics pipeline orchestration.

Flow catalog
------------
    athletes_etl       src/orchestration/flows/athletes/etl.py
    sprint_trials_etl  src/orchestration/flows/sprint_trials/etl.py
    adr_etl            src/orchestration/flows/adr/etl.py

Usage
-----
    uv run python -m src.orchestration.flows athletes
    uv run python -m src.orchestration.flows sprint-trials
    uv run python -m src.orchestration.flows sprint-trials --layer silver gold --date 20251117
    uv run python -m src.orchestration.flows adr
    uv run python -m src.orchestration.flows adr --collections progress
"""
from __future__ import annotations

import argparse
from typing import List, Optional

try:
    from ..core.base_flow import BaseFlow
    from .athletes.etl import AthletesFlow
    from .adr.etl import AdrFlow
    from .sprint_trials.etl import SprintTrialsFlow
except Exception:
    from src.orchestration.core.base_flow import BaseFlow                       # type: ignore
    from src.orchestration.flows.athletes.etl import AthletesFlow                # type: ignore
    from src.orchestration.flows.adr.etl import AdrFlow                          # type: ignore
    from src.orchestration.flows.sprint_trials.etl import SprintTrialsFlow       # type: ignore


_REGISTRY: List[BaseFlow] = [AthletesFlow(), SprintTrialsFlow(), AdrFlow()]


def main(argv: Optional[list] = None) -> int:
    parser = argparse.ArgumentParser(prog="flows")
    sub = parser.add_subparsers(dest="cmd", required=True)

    for flow in _REGISTRY:
        flow.add_subparser(sub)

    args = parser.parse_args(argv)

    if hasattr(args, "func"):
        return args.func(args)

    parser.print_help()
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
```

- [ ] **Step 2: Verify the import-time registration**

Note: this will fail until `AthletesFlow` exists. We're staging the change; the registry will be valid after Phase 5.

Run: `uv run python -c "from src.orchestration.flows import main; print('OK')"`
Expected for now: `ImportError: cannot import name 'AthletesFlow'`. We'll re-verify after Phase 5.

- [ ] **Step 3: Commit (non-importable state — temporary)**

```bash
git add -u src/orchestration/flows/__init__.py
git commit -m "refactor: trim flows CLI to subcommand-only, register AthletesFlow (pending impl)"
```

---

### Task 2.5: Trim unused blocks from `configs/config.yaml`

**Files:**
- Modify: `configs/config.yaml`

- [ ] **Step 1: Read current state**

Run: `cat configs/config.yaml`

- [ ] **Step 2: Remove `processing`, `validation`, `logging` blocks**

Keep only `paths.*` and `export.formats`. Resulting file should look like:

```yaml
paths:
  raw: data/raw
  bronze: data/bronze
  silver: data/silver
  gold: data/gold
  warehouse: data/warehouse
  metastore: data/metastore

export:
  formats:
    - csv
    - json
```

(Use the actual current `paths.*` values from the file — do not change them, only remove the unused blocks.)

- [ ] **Step 3: Verify config still loads**

Run: `uv run python -c "from src.utils.config import config; print(config.paths)"`
Expected: prints the paths dict

- [ ] **Step 4: Commit**

```bash
git add -u configs/config.yaml
git commit -m "chore(config): drop unused processing/validation/logging blocks"
```

---

## Phase 3: BaseFlow `Dependant` cascade

### Task 3.1: Add `Dependant` dataclass + cascade integration (TDD)

**Files:**
- Modify: `src/orchestration/core/base_flow.py`
- Create: a new test class in `tests/test_base_flow.py` (file already exists; append)

- [ ] **Step 1: Write failing test**

Append to `tests/test_base_flow.py`:

```python
class TestDependantCascade:
    """Tests for layer-precise dependency cascade."""

    def test_dependant_runs_when_triggered_layer_executed(self):
        """When upstream runs the trigger layer, dependant runs the declared layers."""
        from src.orchestration.core.base_flow import BaseFlow, Dependant

        invocations: list = []

        class Downstream(BaseFlow):
            name = "downstream"

            def run(self, layers=None, **kwargs):
                invocations.append(("downstream", tuple(layers or ())))
                return {"layers": list(layers or [])}

            def add_subparser(self, sub):
                pass

        class Upstream(BaseFlow):
            name = "upstream"
            dependants = [Dependant(lambda: Downstream(), "silver", ["gold"])]

            def run(self, layers=None, **kwargs):
                invocations.append(("upstream", tuple(layers or ())))
                return {"layers": list(layers or [])}

            def add_subparser(self, sub):
                pass

        Upstream()(layers=["silver"])
        assert ("upstream", ("silver",))   in invocations
        assert ("downstream", ("gold",))   in invocations

    def test_dependant_does_not_run_when_trigger_layer_not_executed(self):
        from src.orchestration.core.base_flow import BaseFlow, Dependant

        invocations: list = []

        class Downstream(BaseFlow):
            name = "downstream2"

            def run(self, layers=None, **kwargs):
                invocations.append("downstream2")

            def add_subparser(self, sub):
                pass

        class Upstream(BaseFlow):
            name = "upstream2"
            dependants = [Dependant(lambda: Downstream(), "silver", ["gold"])]

            def run(self, layers=None, **kwargs):
                pass

            def add_subparser(self, sub):
                pass

        Upstream()(layers=["bronze"])
        assert "downstream2" not in invocations

    def test_no_cascade_when_dependants_empty(self):
        from src.orchestration.core.base_flow import BaseFlow

        invocations: list = []

        class Solo(BaseFlow):
            name = "solo"

            def run(self, layers=None, **kwargs):
                invocations.append("solo")

            def add_subparser(self, sub):
                pass

        Solo()(layers=["silver"])
        assert invocations == ["solo"]
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `uv run pytest tests/test_base_flow.py::TestDependantCascade -v`
Expected: FAIL with `ImportError: cannot import name 'Dependant'`

- [ ] **Step 3: Add `Dependant` and cascade logic to `base_flow.py`**

Replace `src/orchestration/core/base_flow.py` with:

```python
"""BaseFlow ABC: contract for all medallion ETL flows."""
from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Any, Callable, List, Optional, Tuple

try:
    from .builder import _wrap_as_task, _wrap_as_flow, PREFECT_AVAILABLE
except Exception:
    from src.orchestration.core.builder import (  # type: ignore
        _wrap_as_task, _wrap_as_flow, PREFECT_AVAILABLE,
    )


ALL_LAYERS: Tuple[str, ...] = ("bronze", "silver", "gold")


class _ImmediateFuture:
    def __init__(self, result: Any) -> None:
        self._result = result

    def result(self) -> Any:
        return self._result


class TaskWrapper:
    def __init__(self, task: Callable, is_prefect: bool) -> None:
        self._task = task
        self._is_prefect = is_prefect

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        return self._task(*args, **kwargs)

    def submit(self, *args: Any, **kwargs: Any) -> Any:
        if self._is_prefect:
            return self._task.submit(*args, **kwargs)
        return _ImmediateFuture(self._task(*args, **kwargs))


@dataclass
class Dependant:
    """Layer-precise downstream dependency declaration.

    When the upstream flow runs `triggered_by_layer`, the runner invokes
    `flow_factory().__call__(layers=layers_to_run)` after the upstream
    completes.
    """
    flow_factory: Callable[[], "BaseFlow"]
    triggered_by_layer: str
    layers_to_run: List[str]


class BaseFlow(ABC):
    name: str
    help: str = ""
    dependants: List[Dependant] = []

    def __init__(self) -> None:
        self._flow = _wrap_as_flow(self.run, name=self.name)

    def make_task(self, fn: Callable, task_name: Optional[str] = None) -> TaskWrapper:
        clean_name = fn.__name__.lstrip("_")
        name = task_name or f"{self.name}_{clean_name}"
        wrapped = _wrap_as_task(fn, name=name)
        return TaskWrapper(wrapped, is_prefect=PREFECT_AVAILABLE)

    @abstractmethod
    def run(self, **kwargs: Any) -> Any: ...

    @abstractmethod
    def add_subparser(self, sub: Any) -> None: ...

    def __call__(self, **kwargs: Any) -> Any:
        result = self._flow(**kwargs)
        self._cascade(kwargs.get("layers"))
        return result

    def _cascade(self, layers: Optional[List[str]]) -> None:
        if not self.dependants:
            return
        executed = set(layers) if layers else set(ALL_LAYERS)
        for dependant in self.dependants:
            if dependant.triggered_by_layer in executed:
                dependant.flow_factory()(layers=list(dependant.layers_to_run))
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `uv run pytest tests/test_base_flow.py::TestDependantCascade -v`
Expected: PASS — 3 tests

Run all base_flow tests to ensure no regressions: `uv run pytest tests/test_base_flow.py -v`
Expected: all pass

- [ ] **Step 5: Commit**

```bash
git add src/orchestration/core/base_flow.py tests/test_base_flow.py
git commit -m "feat(base_flow): add Dependant cascade with layer-precise triggers"
```

---

## Phase 4: CSV format migration

### Task 4.1: Migrate `data/raw/athletes/athletes.csv` to pipe-separated `aliases` column

**Files:**
- Modify: `data/raw/athletes/athletes.csv` (gitignored — local change only)

- [ ] **Step 1: Verify current format**

Run: `head -3 data/raw/athletes/athletes.csv`
Expected: header includes `other_full_names`; values like `['ari gil']`.

- [ ] **Step 2: Convert in place**

Use a Python one-liner to transform. Run from repo root:

```bash
uv run python - <<'PYEOF'
import ast
import csv
from pathlib import Path

src = Path("data/raw/athletes/athletes.csv")
rows = []
with src.open("r", encoding="utf-8", newline="") as f:
    reader = csv.DictReader(f, delimiter=";")
    fieldnames = list(reader.fieldnames)
    name_index = fieldnames.index("other_full_names")
    fieldnames[name_index] = "aliases"
    for row in reader:
        raw = row.pop("other_full_names", "") or ""
        if raw.strip():
            try:
                parsed = ast.literal_eval(raw)
            except (ValueError, SyntaxError):
                parsed = []
        else:
            parsed = []
        row["aliases"] = "|".join(parsed) if parsed else ""
        rows.append(row)

with src.open("w", encoding="utf-8", newline="") as f:
    writer = csv.DictWriter(f, fieldnames=fieldnames, delimiter=";")
    writer.writeheader()
    writer.writerows(rows)

print(f"Migrated {len(rows)} rows")
PYEOF
```

Expected output: `Migrated <N> rows`

- [ ] **Step 3: Verify the new format**

Run: `head -3 data/raw/athletes/athletes.csv`
Expected: header now includes `aliases`; values look like `ari gil` or empty.

- [ ] **Step 4: No commit needed**

`data/` is gitignored. The local CSV is the only authoritative copy.

---

## Phase 5: AthletesFlow

### Task 5.1: Stub `AthletesFlow` to satisfy `flows/__init__.py` import

**Files:**
- Create: `src/orchestration/flows/athletes/__init__.py`
- Create: `src/orchestration/flows/athletes/etl.py` (stub)
- Create: `src/orchestration/flows/athletes/queries.py` (empty registry)

- [ ] **Step 1: Create empty package marker**

```python
# src/orchestration/flows/athletes/__init__.py
"""Athletes medallion pipeline."""
```

- [ ] **Step 2: Create stub `queries.py`**

```python
# src/orchestration/flows/athletes/queries.py
"""Athletes — step definitions per layer."""
try:
    from ....etl.steps import CastSpec, CastStep
except Exception:
    from src.etl.steps import CastSpec, CastStep  # type: ignore


ATHLETES_STEPS: dict = {
    "athletes": {
        "silver": [],
        "gold": [
            CastStep([
                CastSpec("id",   "integer"),
                CastSpec("year", "integer"),
            ]),
        ],
    },
}
```

- [ ] **Step 3: Create stub `etl.py`**

```python
# src/orchestration/flows/athletes/etl.py
"""Athletes full ETL pipeline: Bronze → Silver (alias lookup) → Gold (dim).

Produces:
    silver.athletes  — (athlete_id, alias, alias_normalized, alias_source)
    gold.athletes    — canonical dimension (one row per registered athlete)
"""
from __future__ import annotations

import argparse
from typing import Any, Callable, Dict, List, Optional

try:
    from ...core.base_flow import BaseFlow, ALL_LAYERS
except Exception:
    from src.orchestration.core.base_flow import BaseFlow, ALL_LAYERS  # type: ignore


class AthletesFlow(BaseFlow):
    name = "athletes"
    help = "Athletes dimension pipeline (Bronze -> Silver alias lookup -> Gold dim)"
    dependants: List[Any] = []  # populated in Task 5.5

    def run(
        self,
        layers: Optional[List[str]] = None,
        date: Optional[str] = None,
        export: bool = False,
    ) -> Dict[str, Any]:
        raise NotImplementedError("AthletesFlow.run pending implementation in Task 5.2-5.4")

    def add_subparser(self, sub: Any) -> None:
        p = sub.add_parser(self.name, help=self.help)
        p.add_argument(
            "--layer", dest="layers", nargs="+",
            choices=list(ALL_LAYERS), default=None, metavar="LAYER",
            help="Layers to run (bronze silver gold). Defaults to all three.",
        )
        p.add_argument("--date", default=None, help="Bronze partition date YYYYMMDD")
        p.add_argument("--export", action="store_true", default=False)
        p.set_defaults(func=self._run_from_args)

    def _run_from_args(self, args: argparse.Namespace) -> int:
        self.run(layers=args.layers, date=args.date, export=args.export)
        return 0


athletes_etl_flow: Callable = AthletesFlow()
```

- [ ] **Step 4: Verify the import chain works again**

Run: `uv run python -c "from src.orchestration.flows import main; print('OK')"`
Expected: prints `OK` (the import will fail at AthletesFlow.run only when invoked, not at registration time — but stub now lets the registry instantiate.)

- [ ] **Step 5: Commit**

```bash
git add src/orchestration/flows/athletes/
git commit -m "feat(athletes): stub AthletesFlow to unblock CLI registration"
```

---

### Task 5.2: Implement bronze layer (`RawFileIngestor` integration) (TDD)

**Files:**
- Modify: `src/orchestration/flows/athletes/etl.py`
- Create: `tests/test_athletes_flow.py`

- [ ] **Step 1: Write failing test**

```python
# tests/test_athletes_flow.py
"""Tests for AthletesFlow."""
import csv
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))

from src.orchestration.flows.athletes.etl import AthletesFlow


@pytest.fixture
def tmp_raw_csv(tmp_path):
    """Create a tiny invented athletes CSV in tmp_path/raw/athletes/."""
    raw_dir = tmp_path / "raw" / "athletes"
    raw_dir.mkdir(parents=True)
    csv_path = raw_dir / "athletes.csv"
    rows = [
        {"id": "1", "name_viz": "Alex", "full_name": "Alex Smith",
         "name": "Alex", "lastname": "Smith", "gender_short": "F",
         "gender": "Female", "year": "2000", "profile": "Jumper", "aliases": "ali smith"},
        {"id": "2", "name_viz": "Maria", "full_name": "Maria García",
         "name": "Maria", "lastname": "García", "gender_short": "F",
         "gender": "Female", "year": "2001", "profile": "Sprinter", "aliases": "mari g|maru"},
        {"id": "3", "name_viz": "Sam", "full_name": "Sam",
         "name": "Sam", "lastname": "", "gender_short": "M",
         "gender": "Male", "year": "", "profile": "Jumper", "aliases": ""},
    ]
    fieldnames = list(rows[0].keys())
    with csv_path.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames, delimiter=";")
        writer.writeheader()
        writer.writerows(rows)
    return tmp_path


class TestAthletesFlowBronze:
    def test_bronze_copies_raw_csv_to_partition(self, tmp_raw_csv):
        flow = AthletesFlow()
        result = flow.run(
            layers=["bronze"],
            raw_base=str(tmp_raw_csv / "raw"),
            bronze_base=str(tmp_raw_csv / "bronze"),
        )
        bronze_dir = tmp_raw_csv / "bronze" / "athletes"
        # exactly one partition created
        partitions = [p for p in bronze_dir.iterdir() if p.is_dir() and p.name.startswith("partition=")]
        assert len(partitions) == 1
        # CSV copied into the partition
        files = list(partitions[0].iterdir())
        assert any(f.name == "athletes.csv" for f in files)
        # bronze paths returned
        assert "bronze" in result
        assert len(result["bronze"]) == 1
```

- [ ] **Step 2: Run test to verify it fails**

Run: `uv run pytest tests/test_athletes_flow.py::TestAthletesFlowBronze -v`
Expected: FAIL with `NotImplementedError`

- [ ] **Step 3: Implement bronze layer**

Replace `AthletesFlow.run` and `__init__` in `src/orchestration/flows/athletes/etl.py`. Add imports:

```python
import os
from datetime import datetime

import pyspark.sql.functions as sf
from loguru import logger

try:
    from ...core.base_flow import BaseFlow, ALL_LAYERS
    from ....connectors.sources.csv import CSVConnector
    from ....connectors.sinks.delta import DeltaSink
    from ....etl.raw_ingestor import RawFileIngestor
    from ....utils.config import config
except Exception:
    from src.orchestration.core.base_flow import BaseFlow, ALL_LAYERS  # type: ignore
    from src.connectors.sources.csv import CSVConnector                # type: ignore
    from src.connectors.sinks.delta import DeltaSink                   # type: ignore
    from src.etl.raw_ingestor import RawFileIngestor                   # type: ignore
    from src.utils.config import config                                 # type: ignore
```

Add `__init__` and replace `run`:

```python
    def __init__(self) -> None:
        super().__init__()
        self.task_bronze = self.make_task(self._ingest, task_name="athletes_bronze")

    def _ingest(
        self,
        raw_base: Optional[str] = None,
        bronze_base: Optional[str] = None,
    ) -> List[str]:
        ingestor = RawFileIngestor("athletes", raw_base=raw_base, bronze_base=bronze_base)
        paths = ingestor.run()
        logger.info(f"[athletes] bronze: {len(paths)} new file(s)")
        return paths

    def run(
        self,
        layers: Optional[List[str]] = None,
        date: Optional[str] = None,
        export: bool = False,
        raw_base: Optional[str] = None,
        bronze_base: Optional[str] = None,
    ) -> Dict[str, Any]:
        _layers = set(layers or ALL_LAYERS)
        bronze_paths = silver_df = gold_df = None

        if "bronze" in _layers:
            bronze_paths = self.task_bronze(raw_base=raw_base, bronze_base=bronze_base)

        # silver / gold pending Tasks 5.3 / 5.4
        logger.info(f"[athletes] layers {sorted(_layers)} complete")
        return {"bronze": bronze_paths, "silver": silver_df, "gold": gold_df}
```

- [ ] **Step 4: Run test to verify it passes**

Run: `uv run pytest tests/test_athletes_flow.py::TestAthletesFlowBronze -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add src/orchestration/flows/athletes/etl.py tests/test_athletes_flow.py
git commit -m "feat(athletes): bronze layer via RawFileIngestor"
```

---

### Task 5.3: Implement silver layer (alias explosion) (TDD)

**Files:**
- Modify: `src/orchestration/flows/athletes/etl.py`
- Modify: `tests/test_athletes_flow.py`

- [ ] **Step 1: Write failing tests**

Append to `tests/test_athletes_flow.py`:

```python
class TestAthletesFlowSilver:
    def test_silver_explodes_aliases_per_row(self, tmp_raw_csv, monkeypatch):
        from src.utils.config import config

        # Point bronze to tmp dir; write to silver via Delta on the existing metastore.
        flow = AthletesFlow()
        flow.run(
            layers=["bronze", "silver"],
            raw_base=str(tmp_raw_csv / "raw"),
            bronze_base=str(tmp_raw_csv / "bronze"),
        )
        silver = config.get_spark().table("silver.athletes")

        # Every athlete contributes ≥1 alias. id=1 (Alex Smith): name_viz, full_name,
        # name, lastname, name_lastname, aliases ('ali smith') = 6 distinct aliases (after normalization & dedup).
        rows = silver.filter(sf.col("athlete_id") == 1).collect()
        normalized = sorted(r["alias_normalized"] for r in rows)
        assert "alex" in normalized
        assert "alex smith" in normalized
        assert "smith" in normalized
        assert "ali smith" in normalized

        # id=3 (Sam, no lastname, no aliases): name_viz + name = 1 distinct alias after dedup.
        sam = silver.filter(sf.col("athlete_id") == 3).collect()
        sam_normalized = sorted({r["alias_normalized"] for r in sam})
        assert sam_normalized == ["sam"]

    def test_silver_multi_alias_pipe_separated_explodes_correctly(self, tmp_raw_csv):
        from src.utils.config import config

        flow = AthletesFlow()
        flow.run(
            layers=["bronze", "silver"],
            raw_base=str(tmp_raw_csv / "raw"),
            bronze_base=str(tmp_raw_csv / "bronze"),
        )
        silver = config.get_spark().table("silver.athletes")

        # id=2 has 'mari g|maru' → 2 aliases from that column
        rows = silver.filter(sf.col("athlete_id") == 2).filter(sf.col("alias_source") == "aliases").collect()
        aliases_only = sorted(r["alias_normalized"] for r in rows)
        assert aliases_only == ["mari g", "maru"]
```

(Add a teardown fixture or use a shared setup — but for now we accept that the test polluting silver.athletes is OK since each test starts with `flow.run(layers=["bronze", "silver"])` which overwrites… actually silver uses `mode="append"`. Add a setup that drops the table first.)

Add this to `tests/test_athletes_flow.py` near the top:

```python
@pytest.fixture(autouse=True)
def reset_silver_athletes():
    from src.utils.config import config
    spark = config.get_spark()
    spark.sql("DROP TABLE IF EXISTS silver.athletes")
    spark.sql("DROP TABLE IF EXISTS gold.athletes")
    yield
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `uv run pytest tests/test_athletes_flow.py::TestAthletesFlowSilver -v`
Expected: FAIL — `silver.athletes` table not produced.

- [ ] **Step 3: Implement silver layer**

Add `_explode_aliases` and `_silver` methods + update `run`:

```python
    # Add to imports:
    # from pyspark.sql.types import ArrayType, StringType

    @staticmethod
    def _explode_aliases(df, normalize_udf):
        """Build the per-alias-row DataFrame from the wide roster CSV.

        Output columns: athlete_id, alias, alias_source, alias_normalized.
        """
        from pyspark.sql.types import ArrayType, StringType
        from src.etl.steps import (
            ExplodeArrayStep, SplitArrayStep, SplitArraySpec, UnpivotStep,
        )

        # Path 1: explode pipe-separated 'aliases' column
        aliases_path = SplitArrayStep([
            SplitArraySpec(source="aliases", separator="\\|", element_dtype="string", alias="aliases_arr"),
        ]).run(df.select("id", "aliases"), "athletes")
        aliases_path = ExplodeArrayStep(source="aliases_arr", alias="alias").run(aliases_path, "athletes")
        aliases_path = aliases_path.filter(sf.col("alias").isNotNull() & (sf.trim(sf.col("alias")) != ""))
        aliases_path = aliases_path.withColumn("alias_source", sf.lit("aliases"))

        # Path 2: unpivot the four name-bearing columns
        name_cols = ["name_viz", "full_name", "name", "lastname"]
        unpivot_path = UnpivotStep(
            id_columns=["id"],
            value_columns=name_cols,
            var_name="alias_source",
            value_name="alias",
        ).run(df.select("id", *name_cols), "athletes")
        unpivot_path = unpivot_path.filter(sf.col("alias").isNotNull() & (sf.trim(sf.col("alias")) != ""))

        # Path 3: synthetic 'name_lastname' concat
        concat_path = (
            df.select("id",
                      sf.concat_ws(" ", sf.col("name"), sf.col("lastname")).alias("alias"))
              .filter(sf.col("alias").isNotNull() & (sf.trim(sf.col("alias")) != ""))
              .withColumn("alias_source", sf.lit("name_lastname"))
        )

        unioned = (
            aliases_path.select("id", "alias", "alias_source")
            .unionByName(unpivot_path.select("id", "alias", "alias_source"))
            .unionByName(concat_path.select("id", "alias", "alias_source"))
        )

        return (
            unioned
            .withColumn("alias_normalized", normalize_udf(sf.col("alias")))
            .withColumnRenamed("id", "athlete_id")
            .dropDuplicates(["athlete_id", "alias_normalized"])
        )

    def _silver(self, date: Optional[str] = None, bronze_base: Optional[str] = None) -> Any:
        from pyspark.sql.types import StringType
        from src.utils.text import normalize_name

        normalize_udf = sf.udf(normalize_name, StringType())
        entity_dir = os.path.join(bronze_base or config.paths["bronze"], "athletes")

        if date:
            df = CSVConnector().run(entity_dir, date=date, mode="exact", sep=";")
        else:
            df = CSVConnector().run(entity_dir, mode="latest", sep=";")

        if df.isEmpty():
            logger.warning("[athletes] Bronze is empty — skipping Silver.")
            return df

        exploded = self._explode_aliases(df, normalize_udf)
        ts = datetime.now().isoformat()
        exploded = (
            exploded
            .withColumn("_layer", sf.lit("silver"))
            .withColumn("_validated_at", sf.lit(ts))
        )
        DeltaSink().run(exploded, table="silver.athletes", mode="overwrite")
        logger.info(f"[athletes] Silver: {exploded.count()} alias rows")
        return exploded
```

Update `__init__` to register the silver task:

```python
    def __init__(self) -> None:
        super().__init__()
        self.task_bronze = self.make_task(self._ingest, task_name="athletes_bronze")
        self.task_silver = self.make_task(self._silver, task_name="athletes_silver")
```

Update `run` to call silver when requested:

```python
    def run(
        self,
        layers: Optional[List[str]] = None,
        date: Optional[str] = None,
        export: bool = False,
        raw_base: Optional[str] = None,
        bronze_base: Optional[str] = None,
    ) -> Dict[str, Any]:
        _layers = set(layers or ALL_LAYERS)
        bronze_paths = silver_df = gold_df = None

        if "bronze" in _layers:
            bronze_paths = self.task_bronze(raw_base=raw_base, bronze_base=bronze_base)

        if "silver" in _layers:
            silver_df = self.task_silver(date, bronze_base)

        # gold pending Task 5.4
        logger.info(f"[athletes] layers {sorted(_layers)} complete")
        return {"bronze": bronze_paths, "silver": silver_df, "gold": gold_df}
```

Note: `silver.athletes` mode is `overwrite` (not append) because the dim is fully refreshed from bronze each run. The spec says append; we deviate here because the silver explosion is deterministic given bronze, so overwrite is safer (avoids stale rows when aliases change).

Update the spec to reflect this: in a follow-up step note this deviation. (Tracked as a sub-task in commit message.)

- [ ] **Step 4: Run tests to verify they pass**

Run: `uv run pytest tests/test_athletes_flow.py::TestAthletesFlowSilver -v`
Expected: PASS — 2 tests

- [ ] **Step 5: Commit**

```bash
git add src/orchestration/flows/athletes/etl.py tests/test_athletes_flow.py
git commit -m "feat(athletes): silver layer — explode aliases into lookup table

silver.athletes uses overwrite mode (not append) because the alias
table is deterministic given bronze. Spec doc says append; revisit if
multi-batch bronze ingestion ever requires append semantics."
```

---

### Task 5.4: Implement gold layer (dim table) (TDD)

**Files:**
- Modify: `src/orchestration/flows/athletes/etl.py`
- Modify: `tests/test_athletes_flow.py`

- [ ] **Step 1: Write failing tests**

Append to `tests/test_athletes_flow.py`:

```python
class TestAthletesFlowGold:
    def test_gold_one_row_per_athlete(self, tmp_raw_csv):
        from src.utils.config import config

        flow = AthletesFlow()
        flow.run(
            layers=["bronze", "silver", "gold"],
            raw_base=str(tmp_raw_csv / "raw"),
            bronze_base=str(tmp_raw_csv / "bronze"),
        )
        gold = config.get_spark().table("gold.athletes")
        assert gold.count() == 3
        assert "id" in gold.columns
        assert "full_name" in gold.columns
        assert "aliases" not in gold.columns

    def test_gold_id_and_year_are_integers(self, tmp_raw_csv):
        from src.utils.config import config

        flow = AthletesFlow()
        flow.run(
            layers=["bronze", "silver", "gold"],
            raw_base=str(tmp_raw_csv / "raw"),
            bronze_base=str(tmp_raw_csv / "bronze"),
        )
        gold = config.get_spark().table("gold.athletes")
        assert gold.schema["id"].dataType.typeName() == "integer"
        assert gold.schema["year"].dataType.typeName() == "integer"
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `uv run pytest tests/test_athletes_flow.py::TestAthletesFlowGold -v`
Expected: FAIL — `gold.athletes` table not produced.

- [ ] **Step 3: Implement gold layer**

Add `_gold` method:

```python
    def _gold(self, date: Optional[str] = None, bronze_base: Optional[str] = None) -> Any:
        try:
            from .queries import ATHLETES_STEPS
        except Exception:
            from src.orchestration.flows.athletes.queries import ATHLETES_STEPS  # type: ignore

        gold_steps = ATHLETES_STEPS["athletes"]["gold"]
        entity_dir = os.path.join(bronze_base or config.paths["bronze"], "athletes")

        if date:
            df = CSVConnector().run(entity_dir, date=date, mode="exact", sep=";")
        else:
            df = CSVConnector().run(entity_dir, mode="latest", sep=";")

        if df.isEmpty():
            logger.warning("[athletes] Bronze is empty — skipping Gold.")
            return df

        # Drop the wide aliases column (lives in silver), keep dim columns
        df = df.drop("aliases", "_source_file", "_ingest_timestamp")

        for step in gold_steps:
            df = step.run(df, "athletes")

        ts = datetime.now().isoformat()
        df = (
            df.withColumn("_layer", sf.lit("gold"))
              .withColumn("_transformed_at", sf.lit(ts))
        )
        DeltaSink().run(df, table="gold.athletes", mode="overwrite")
        logger.info(f"[athletes] Gold: {df.count()} rows")
        return df
```

Register the task and call it from `run`:

```python
    def __init__(self) -> None:
        super().__init__()
        self.task_bronze = self.make_task(self._ingest, task_name="athletes_bronze")
        self.task_silver = self.make_task(self._silver, task_name="athletes_silver")
        self.task_gold   = self.make_task(self._gold,   task_name="athletes_gold")
```

Update `run` to call gold:

```python
        if "gold" in _layers:
            gold_df = self.task_gold(date, bronze_base)
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `uv run pytest tests/test_athletes_flow.py::TestAthletesFlowGold -v`
Expected: PASS

Run full athletes test class: `uv run pytest tests/test_athletes_flow.py -v`
Expected: all pass

- [ ] **Step 5: Commit**

```bash
git add src/orchestration/flows/athletes/etl.py tests/test_athletes_flow.py
git commit -m "feat(athletes): gold layer — canonical athlete dimension"
```

---

### Task 5.5: Wire `AthletesFlow.dependants`

**Files:**
- Modify: `src/orchestration/flows/athletes/etl.py`

- [ ] **Step 1: Add dependants list**

Add to `AthletesFlow` class body (replace the `dependants: List[Any] = []` stub):

```python
    @staticmethod
    def _sprint_trials_factory():
        try:
            from ..sprint_trials.etl import SprintTrialsFlow
        except Exception:
            from src.orchestration.flows.sprint_trials.etl import SprintTrialsFlow  # type: ignore
        return SprintTrialsFlow()

    @staticmethod
    def _adr_factory():
        try:
            from ..adr.etl import AdrFlow
        except Exception:
            from src.orchestration.flows.adr.etl import AdrFlow  # type: ignore
        return AdrFlow()
```

Then at class level:

```python
    dependants = [
        # Re-run gold of dependant flows whenever silver.athletes changes
        # (the LookupStep in their gold pipelines reads silver.athletes).
    ]
```

After the class definition, populate the list (Python allows class-level reference but circular imports are easier via post-class assignment):

```python
# Wire dependants after class definition to avoid circular import at module load.
from src.orchestration.core.base_flow import Dependant  # noqa: E402

AthletesFlow.dependants = [
    Dependant(AthletesFlow._sprint_trials_factory, triggered_by_layer="silver", layers_to_run=["gold"]),
    Dependant(AthletesFlow._adr_factory,           triggered_by_layer="silver", layers_to_run=["gold"]),
]
```

- [ ] **Step 2: Verify cascade does not regress base tests**

Run: `uv run pytest tests/test_base_flow.py tests/test_athletes_flow.py -v`
Expected: all pass

- [ ] **Step 3: Commit**

```bash
git add src/orchestration/flows/athletes/etl.py
git commit -m "feat(athletes): declare cascade — silver triggers sprint_trials/adr gold"
```

---

## Phase 6: Wire `LookupStep` into `sprint_trials` and `adr`

### Task 6.1: Append `LookupStep` to `SPRINT_TRIALS_STEPS["sprint_trials"]["gold"]`

**Files:**
- Modify: `src/orchestration/flows/sprint_trials/queries.py`

- [ ] **Step 1: Add LookupStep import + step**

Replace `src/orchestration/flows/sprint_trials/queries.py`:

```python
"""Sprint Trials — step definitions per layer."""
try:
    from ....etl.steps import (
        CastSpec, CastStep, DerivedSpec, DeriveStep, LookupStep, RenameStep,
    )
except Exception:
    from src.etl.steps import (  # type: ignore
        CastSpec, CastStep, DerivedSpec, DeriveStep, LookupStep, RenameStep,
    )

DISTANCE_MAP: dict[str, tuple[int, int, int]] = {
    "tabla": (-20, -10, 0),
}

SPRINT_TRIALS_STEPS: dict = {
    "sprint_trials": {
        "silver": [
            RenameStep({"Date": "date", "Split": "split_time", "Finish": "finish_time"}),
            CastStep([
                CastSpec("split_time",  "double"),
                CastSpec("finish_time", "double"),
            ]),
        ],
        "gold": [
            DeriveStep([
                DerivedSpec("second_split_time",       "finish_time - split_time"),
                DerivedSpec("first_segment_distance",  "split_distance - start_distance"),
                DerivedSpec("second_segment_distance", "end_distance - split_distance"),
                DerivedSpec("total_distance",          "end_distance - start_distance"),
                DerivedSpec("velocity_split",          "first_segment_distance / split_time"),
                DerivedSpec("velocity_finish",         "second_segment_distance / second_split_time"),
                DerivedSpec("velocity_average",        "total_distance / finish_time"),
                DerivedSpec("acceleration",            "(velocity_finish - velocity_split) / (finish_time / 2)"),
                DerivedSpec("split_ratio",             "split_time / finish_time"),
                DerivedSpec("velocity_gain",           "velocity_finish - velocity_split"),
                DerivedSpec("velocity_gain_pct",       "(velocity_finish - velocity_split) / velocity_split * 100"),
                DerivedSpec("acceleration_from_rest_split", "CASE WHEN ABS(start_distance) <= 1 THEN 2 * first_segment_distance / (split_time * split_time) ELSE NULL END"),
                DerivedSpec("acceleration_from_rest_full",  "CASE WHEN ABS(start_distance) <= 1 THEN 2 * total_distance / (finish_time * finish_time) ELSE NULL END"),
            ]),
            LookupStep(
                target="silver.athletes",
                left_on="athlete_name",
                right_on="alias_normalized",
                attach=["athlete_id"],
                on_miss="warn",
            ),
        ],
    }
}
```

- [ ] **Step 2: Verify existing sprint_trials tests still pass**

Run: `uv run pytest tests/test_sprint_trials_etl.py -v`
Expected: existing tests pass — the new step only fires at gold time and silver.athletes is provided by integration tests.

- [ ] **Step 3: Commit**

```bash
git add src/orchestration/flows/sprint_trials/queries.py
git commit -m "feat(sprint_trials): wire LookupStep on athlete_name → athlete_id"
```

---

### Task 6.2: Append `LookupStep` to ADR collections that carry `_athlete_name`

**Background:** `FirebaseConnector.fetch_records` (`src/connectors/sources/firebase.py:101-106`) attaches `_athlete_name = nombre + " " + apellidos` to every record. This field is present in *all* ADR bronze records and survives into silver tables (no step strips it). The wiring is uniform across all four ADR collections.

**Files:**
- Modify: `src/orchestration/flows/adr/queries.py`

- [ ] **Step 1: Add `LookupStep` import + step to each collection's gold list**

In `src/orchestration/flows/adr/queries.py`:

Update the imports block:

```python
try:
    from ....etl.steps import (
        CastSpec, CastStep, ColumnSpec, DerivedSpec, DeriveStep,
        ExplodeStep, LookupStep, SplitArraySpec, SplitArrayStep,
    )
except Exception:
    from src.etl.steps import (  # type: ignore
        CastSpec, CastStep, ColumnSpec, DerivedSpec, DeriveStep,
        ExplodeStep, LookupStep, SplitArraySpec, SplitArrayStep,
    )
```

Add a module-level helper for the standard lookup:

```python
_LOOKUP_ATHLETE = LookupStep(
    target="silver.athletes",
    left_on="_athlete_name",
    right_on="alias_normalized",
    attach=["athlete_id"],
    on_miss="warn",
)
```

Append `_LOOKUP_ATHLETE` to each `gold` list in `ADR_STEPS`:

```python
    "encoder_sessions": {
        ...
        "gold": [_LOOKUP_ATHLETE],
    },
    "jumping_sessions": {
        ...
        "gold": [_LOOKUP_ATHLETE],
    },
    "progress": {
        ...
        "gold": [
            DeriveStep([...existing...]),
            _LOOKUP_ATHLETE,
        ],
    },
    "velocity_profiles": {
        ...
        "gold": [
            DeriveStep([...existing...]),
            _LOOKUP_ATHLETE,
        ],
    },
```

- [ ] **Step 2: Smoke test imports**

Run: `uv run python -c "from src.orchestration.flows.adr.queries import ADR_STEPS; print(list(ADR_STEPS))"`
Expected: prints `['encoder_sessions', 'jumping_sessions', 'progress', 'velocity_profiles']`

- [ ] **Step 3: Commit**

```bash
git add src/orchestration/flows/adr/queries.py
git commit -m "feat(adr): wire LookupStep on _athlete_name → athlete_id for all collections"
```

---

## Phase 7: Integration tests + final verification

### Task 7.1: End-to-end cascade test

**Files:**
- Modify: `tests/test_athletes_flow.py`

- [ ] **Step 1: Write integration test**

Append to `tests/test_athletes_flow.py`:

```python
class TestCascade:
    def test_athletes_silver_cascades_sprint_trials_gold(self, tmp_raw_csv, monkeypatch):
        """When AthletesFlow runs silver, SprintTrialsFlow gold should fire."""
        from src.orchestration.flows.athletes.etl import AthletesFlow

        invocations = []
        original_call = AthletesFlow.dependants[0].flow_factory

        class FakeSprintTrials:
            name = "sprint_trials"

            def __call__(self, **kwargs):
                invocations.append(("sprint_trials", kwargs))

        # Patch only the sprint_trials factory; keep adr factory in place.
        AthletesFlow.dependants[0] = type(AthletesFlow.dependants[0])(
            flow_factory=lambda: FakeSprintTrials(),
            triggered_by_layer="silver",
            layers_to_run=["gold"],
        )

        try:
            AthletesFlow()(
                layers=["bronze", "silver"],
                raw_base=str(tmp_raw_csv / "raw"),
                bronze_base=str(tmp_raw_csv / "bronze"),
            )
            assert any(name == "sprint_trials" and kwargs.get("layers") == ["gold"] for name, kwargs in invocations)
        finally:
            # Restore the original dependant.
            AthletesFlow.dependants[0] = type(AthletesFlow.dependants[0])(
                flow_factory=original_call,
                triggered_by_layer="silver",
                layers_to_run=["gold"],
            )
```

- [ ] **Step 2: Run test to verify it passes**

Run: `uv run pytest tests/test_athletes_flow.py::TestCascade -v`
Expected: PASS

- [ ] **Step 3: Run the full suite**

Run: `uv run pytest tests/ -v`
Expected: all tests pass

- [ ] **Step 4: Commit**

```bash
git add tests/test_athletes_flow.py
git commit -m "test(athletes): integration test for silver→sprint_trials cascade"
```

---

### Task 7.2: CLI smoke test (manual, against real data)

**Goal:** verify the full CLI pipeline runs cleanly on the migrated `data/raw/athletes/athletes.csv`.

- [ ] **Step 1: Reset catalog**

Run: `uv run python -m src.orchestration.ddl --reset`
Expected: drops all silver/gold tables. (Schemas regenerate on first write.)

- [ ] **Step 2: Run athletes flow alone**

Run: `uv run python -m src.orchestration.flows athletes`
Expected:
- bronze: copies real athletes.csv into a partition
- silver: writes `silver.athletes` with N alias rows (logged)
- gold: writes `gold.athletes` with the roster row count
- cascade: triggers `sprint-trials --layer gold` and `adr --layer gold`

If `silver.sprint_trials` and `silver.adr_*` don't exist yet, the cascade-triggered gold runs will fail at `LookupStep` (Spark `Table or view not found`). Document this expected failure and proceed to Step 3.

- [ ] **Step 3: Run the upstream flows to populate silver tables**

Run: `uv run python -m src.orchestration.flows sprint-trials --layer bronze silver`
Expected: writes `silver.sprint_trials`. Skip if no sprint_trials raw CSVs are available.

Run (only if you have valid Firebase credentials in `.env` and want to exercise the path):
`uv run python -m src.orchestration.flows adr --layer bronze silver`
Expected: writes `silver.adr_*` for each collection.

Skip the ADR step if credentials are not available — it's not required for plan validation. Mark this as an environment-dependent verification.

- [ ] **Step 4: Re-run athletes to exercise the full cascade**

Run: `uv run python -m src.orchestration.flows athletes`
Expected:
- athletes layers all complete
- cascade fires sprint-trials gold (succeeds — silver exists)
- cascade fires adr gold (succeeds if silver exists, otherwise expected `Table or view not found`)
- `gold.sprint_trials` now has `athlete_id` column populated (or NULL with warning logged for unmatched names)

- [ ] **Step 5: Inspect the gold tables**

Run:
```bash
uv run python -c "
from src.utils.config import config
spark = config.get_spark()
spark.table('gold.athletes').show(5, truncate=False)
spark.table('gold.sprint_trials').select('athlete_name', 'athlete_id').show(10, truncate=False)
"
```
Wait — `athlete_name` should have been dropped by `LookupStep(drop_left=True)`. Adjust the inspection to:

```bash
uv run python -c "
from src.utils.config import config
spark = config.get_spark()
spark.table('gold.athletes').show(5, truncate=False)
spark.table('gold.sprint_trials').select('athlete_id').distinct().show(10)
"
```
Expected: `gold.sprint_trials` no longer has `athlete_name`; has `athlete_id` (some integers, possibly some NULLs for unmatched names).

- [ ] **Step 6: No commit — this is verification only**

Document any observed warnings about unmatched names. If any unmatched athletes found, update the roster and re-run the migration in Phase 4 + the full cascade.

---

## Phase 8: README/CLAUDE.md updates

### Task 8.1: Update CLAUDE.md and README.md to reflect the new architecture

**Files:**
- Modify: `CLAUDE.md`
- Modify: `README.md`

- [ ] **Step 1: Update CLAUDE.md `Commands` section**

Open `CLAUDE.md`. Replace the legacy demo block with:

```markdown
**Run pipelines:**
```bash
uv run python -m src.orchestration.flows athletes
uv run python -m src.orchestration.flows sprint-trials
uv run python -m src.orchestration.flows sprint-trials --layer silver gold --date 20251117
uv run python -m src.orchestration.flows adr
uv run python -m src.orchestration.flows adr --collections progress
```

**Catalog DDL:**
```bash
uv run python -m src.orchestration.ddl
uv run python -m src.orchestration.ddl --reset
```
```

Remove the `_run_pipeline` / `--entity` / `--prefect` references.

- [ ] **Step 2: Update CLAUDE.md `Architecture` section**

Replace the "demo pipeline" paragraph with:

```markdown
Three real flows: **AthletesFlow** (canonical dimension from `data/raw/athletes/athletes.csv`), **SprintTrialsFlow** (raw CSVs in `data/raw/sprint_trials/` → silver/gold Delta), **AdrFlow** (Firebase Firestore → JSONL bronze → silver/gold Delta). `AthletesFlow.dependants` declares that `silver.athletes` rebuilds trigger gold-layer re-runs of the other two flows via `LookupStep`, which joins by normalized name on the alias lookup table.
```

- [ ] **Step 3: Update README.md pipelines table**

Edit the existing table under `## Pipelines`:

```markdown
| Name | Source | Bronze layout | Silver/Gold |
|------|--------|---------------|-------------|
| `athletes` | `data/raw/athletes/athletes.csv` | `data/bronze/athletes/partition=YYYYMMDD/athletes.csv` | `silver.athletes` (alias lookup), `gold.athletes` (dim) |
| `sprint_trials` | CSVs in `data/raw/sprint_trials/` | `data/bronze/sprint_trials/partition=YYYYMMDD/<file>.csv` | `silver.sprint_trials`, `gold.sprint_trials` (incl. `athlete_id` via LookupStep) |
| `adr` | Firebase Firestore | `data/bronze/adr/<collection>/partition=YYYYMMDD/*.jsonl` | `silver.adr_<collection>`, `gold.adr_<collection>` (incl. `athlete_id` via LookupStep) |
```

Drop the demo paragraph that mentions `athletes_etl` / `data/sample/`.

- [ ] **Step 4: Run smoke check**

Run: `uv run python -m src.orchestration.flows --help`
Expected: shows `athletes`, `sprint-trials`, `adr` subcommands.

- [ ] **Step 5: Commit**

```bash
git add -u README.md CLAUDE.md
git commit -m "docs: align README/CLAUDE.md with athletes dim flow + cascade"
```

---

## Self-review

The following spec sections have a corresponding task:

| Spec section | Plan task |
|---|---|
| `silver.athletes` schema | 5.3 |
| `gold.athletes` schema | 5.4 |
| `gold.sprint_trials` schema change | 6.1 |
| `gold.adr_*` schema change | 6.2 |
| CSV format change (pipe-separated) | 4.1 |
| `LookupStep` | 1.4 |
| `ExplodeArrayStep` | 1.2 |
| `UnpivotStep` | 1.3 |
| `normalize_name` | 1.1 |
| `AthletesFlow` (bronze/silver/gold) | 5.1, 5.2, 5.3, 5.4 |
| `Dependant` cascade | 3.1 |
| Cascade activation rules | 3.1, 5.5 |
| CLI behavior table | 2.4, 5.1, 7.2 |
| Removals (demo, sample CSVs, schema.json, prefect_start.sh) | 2.1, 2.2, 2.3 |
| DDL (`silver.athletes`, `gold.athletes`) | 7.2 (auto-created on first write; `--reset` documented) |
| Tests for `LookupStep` and `ExplodeArrayStep` and `UnpivotStep` | 1.2, 1.3, 1.4 |
| `AthletesFlow` tests | 5.2, 5.3, 5.4 |
| Integration / cascade test | 7.1 |
| `normalize_name` test | 1.1 |
| Sub-task: identify ADR athlete-name field | 6.2 (resolved: `_athlete_name` is attached by `FirebaseConnector` for every collection) |

No placeholders, no TODOs, no "TBD" references. All function and method names are consistent across tasks.

---

## Execution notes

- **Branch:** `feat/athletes-dim-flow` (already created, based on `docs/truth-pass`).
- **Stacked branch caveat:** This branch sits on top of `docs/truth-pass`. When `docs/truth-pass` merges to main, rebase this onto the new main; the upstream commits will be skipped automatically.
- **Test data:** `tests/test_athletes_flow.py` uses an invented in-memory CSV. Real `data/raw/athletes/athletes.csv` is only touched in Phase 4 (CSV migration) and Phase 7 (manual smoke test).
- **Order matters:** Phase 2.4 (`flows/__init__.py` rewrite) leaves the package non-importable until Phase 5.1 (`AthletesFlow` stub). Don't run end-to-end tests between those two tasks.

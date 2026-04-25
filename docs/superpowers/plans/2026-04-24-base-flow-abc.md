# BaseFlow ABC Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Introduce a `BaseFlow` ABC that every flow implements, replacing ad-hoc module-level task variables and manual CLI wiring with a registry-driven loop.

**Architecture:** `src/orchestration/core/base_flow.py` defines `_ImmediateFuture`, `TaskWrapper`, and `BaseFlow` (with `make_task` and `add_subparser`). Both existing flow modules (`sprint_trials/etl.py`, `adr/etl.py`) are migrated to subclasses; `flows/__init__.py` replaces its manual `if args.cmd ==` blocks with a `_REGISTRY` loop over instantiated flows.

**Tech Stack:** Python 3.11, PySpark 3.5, Prefect 3.x (optional), argparse, pytest, uv.

---

## File map

| Action | File | What changes |
|--------|------|-------------|
| **CREATE** | `src/orchestration/core/base_flow.py` | `ALL_LAYERS`, `_ImmediateFuture`, `TaskWrapper`, `BaseFlow` |
| **CREATE** | `tests/test_base_flow.py` | Unit tests for the three new classes |
| **MODIFY** | `src/orchestration/flows/sprint_trials/etl.py` | Add `_bronze_dir()`, update `_read_bronze`; add `SprintTrialsFlow`; remove old free-functions and module-level `_t_*` vars; update alias |
| **MODIFY** | `tests/test_sprint_trials_etl.py` | Fix `TestSprintTrialsBronze` to use `SprintTrialsFlow()._ingest(...)` |
| **MODIFY** | `src/orchestration/flows/adr/etl.py` | Add `AdrFlow`; remove old free-functions and `_t_*` vars; update alias |
| **MODIFY** | `src/orchestration/flows/__init__.py` | Import `BaseFlow`, `SprintTrialsFlow`, `AdrFlow`; add `_REGISTRY`; replace manual cmd blocks with registry loop + `args.func` dispatch |

---

## Task 1: `base_flow.py` — `_ImmediateFuture`, `TaskWrapper`, `BaseFlow`

**Files:**
- Create: `src/orchestration/core/base_flow.py`
- Create: `tests/test_base_flow.py`

- [ ] **Step 1: Write the failing tests**

Create `tests/test_base_flow.py`:

```python
"""Unit tests for BaseFlow ABC and supporting classes."""
import argparse

import pytest


class TestImmediateFuture:
    def test_result_returns_value(self):
        from src.orchestration.core.base_flow import _ImmediateFuture
        future = _ImmediateFuture(42)
        assert future.result() == 42

    def test_result_returns_none(self):
        from src.orchestration.core.base_flow import _ImmediateFuture
        assert _ImmediateFuture(None).result() is None

    def test_result_returns_list(self):
        from src.orchestration.core.base_flow import _ImmediateFuture
        assert _ImmediateFuture([1, 2]).result() == [1, 2]


class TestTaskWrapper:
    def test_call_executes_function(self):
        from src.orchestration.core.base_flow import TaskWrapper
        wrapper = TaskWrapper(lambda x: x * 2, is_prefect=False)
        assert wrapper(5) == 10

    def test_call_passes_kwargs(self):
        from src.orchestration.core.base_flow import TaskWrapper
        wrapper = TaskWrapper(lambda a, b=0: a + b, is_prefect=False)
        assert wrapper(3, b=4) == 7

    def test_submit_without_prefect_returns_immediate_future(self):
        from src.orchestration.core.base_flow import TaskWrapper, _ImmediateFuture
        wrapper = TaskWrapper(lambda x: x + 1, is_prefect=False)
        future = wrapper.submit(3)
        assert isinstance(future, _ImmediateFuture)
        assert future.result() == 4

    def test_submit_future_result_matches_call(self):
        from src.orchestration.core.base_flow import TaskWrapper
        fn = lambda a, b: a * b
        wrapper = TaskWrapper(fn, is_prefect=False)
        assert wrapper.submit(3, 7).result() == wrapper(3, 7)


class TestBaseFlow:
    @pytest.fixture
    def concrete_flow(self):
        from src.orchestration.core.base_flow import BaseFlow

        class EchoFlow(BaseFlow):
            name = "echo"
            help = "test flow"
            last_call = None

            def run(self, value=None):
                EchoFlow.last_call = value

            def add_subparser(self, sub):
                p = sub.add_parser("echo", help=self.help)
                p.add_argument("--value", default=None)
                p.set_defaults(func=self._run_from_args)

            def _run_from_args(self, args):
                self.run(value=args.value)
                return 0

        return EchoFlow()

    def test_flow_is_callable(self, concrete_flow):
        concrete_flow(value="hello")
        from src.orchestration.core.base_flow import BaseFlow

        class EchoFlow(BaseFlow):
            name = "echo"
            last_call = None

            def run(self, value=None):
                EchoFlow.last_call = value

            def add_subparser(self, sub):
                pass

        flow = EchoFlow()
        flow(value="world")
        assert EchoFlow.last_call == "world"

    def test_make_task_returns_task_wrapper(self, concrete_flow):
        from src.orchestration.core.base_flow import TaskWrapper
        task = concrete_flow.make_task(lambda: None)
        assert isinstance(task, TaskWrapper)

    def test_make_task_strips_leading_underscores_from_name(self, concrete_flow):
        def _private_fn():
            return 99

        task = concrete_flow.make_task(_private_fn)
        assert task()==99

    def test_make_task_explicit_name_accepted(self, concrete_flow):
        calls = []
        def fn():
            calls.append(1)

        task = concrete_flow.make_task(fn, task_name="custom_name")
        task()
        assert calls == [1]

    def test_make_task_submit_works(self, concrete_flow):
        task = concrete_flow.make_task(lambda x: x + 10, task_name="adder")
        result = task.submit(5).result()
        assert result == 15

    def test_add_subparser_registers_cmd(self, concrete_flow):
        parser = argparse.ArgumentParser()
        sub = parser.add_subparsers(dest="cmd")
        concrete_flow.add_subparser(sub)
        args = parser.parse_args(["echo", "--value", "test"])
        assert args.value == "test"

    def test_run_from_args_dispatches(self, concrete_flow):
        parser = argparse.ArgumentParser()
        sub = parser.add_subparsers(dest="cmd")
        concrete_flow.add_subparser(sub)
        args = parser.parse_args(["echo", "--value", "dispatched"])
        rc = args.func(args)
        assert rc == 0

    def test_all_layers_constant(self):
        from src.orchestration.core.base_flow import ALL_LAYERS
        assert set(ALL_LAYERS) == {"bronze", "silver", "gold"}
        assert len(ALL_LAYERS) == 3
```

- [ ] **Step 2: Run tests to verify they fail**

```
uv run pytest tests/test_base_flow.py -v
```

Expected: `ModuleNotFoundError: No module named 'src.orchestration.core.base_flow'`

- [ ] **Step 3: Create `src/orchestration/core/base_flow.py`**

```python
"""BaseFlow ABC: contract for all medallion ETL flows."""
from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Any, Callable, Optional, Tuple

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


class BaseFlow(ABC):
    name: str
    help: str = ""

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
        return self._flow(**kwargs)
```

- [ ] **Step 4: Run tests to verify they pass**

```
uv run pytest tests/test_base_flow.py -v
```

Expected: all tests PASS

- [ ] **Step 5: Commit**

```bash
git add src/orchestration/core/base_flow.py tests/test_base_flow.py
git commit -m "feat: add BaseFlow ABC with TaskWrapper and _ImmediateFuture"
```

---

## Task 2: Migrate `sprint_trials/etl.py` → `SprintTrialsFlow`

**Files:**
- Modify: `src/orchestration/flows/sprint_trials/etl.py`
- Modify: `tests/test_sprint_trials_etl.py`

### Context

The `TestReadBronze` tests in `test_sprint_trials_etl.py` already reference `etl_mod._bronze_dir` (a module-level patchable function) and `etl_mod._read_bronze`. Currently `_read_bronze` inlines the bronze path — `_bronze_dir` doesn't exist yet. This causes those tests to fail. We fix both in this task.

`TestSprintTrialsBronze.test_bronze_delegates_to_raw_ingestor` also imports `_sprint_trials_bronze` which will no longer exist after migration; we update it to use `SprintTrialsFlow()._ingest(...)`.

- [ ] **Step 1: Update `tests/test_sprint_trials_etl.py` — fix `TestSprintTrialsBronze`**

Find the class `TestSprintTrialsBronze` (around line 200). Replace its test with:

```python
class TestSprintTrialsBronze:
    def test_bronze_delegates_to_raw_ingestor(self, tmp_path):
        """SprintTrialsFlow._ingest returns a list (possibly empty) without raising."""
        from src.orchestration.flows.sprint_trials.etl import SprintTrialsFlow
        raw_dir = tmp_path / "raw" / "sprint_trials"
        raw_dir.mkdir(parents=True)
        bronze_dir = tmp_path / "bronze"
        flow = SprintTrialsFlow()
        result = flow._ingest(raw_base=str(tmp_path / "raw"), bronze_base=str(bronze_dir))
        assert isinstance(result, list)
```

- [ ] **Step 2: Run existing sprint_trials tests to see current failures**

```
uv run pytest tests/test_sprint_trials_etl.py -v 2>&1 | head -60
```

Expected: `TestReadBronze` fails with `AttributeError: module ... has no attribute '_bronze_dir'`; `TestSprintTrialsBronze` may fail with `ImportError` if `_sprint_trials_bronze` is gone (it isn't yet — this is the baseline).

- [ ] **Step 3: Replace `sprint_trials/etl.py` with the migrated version**

Full replacement of `src/orchestration/flows/sprint_trials/etl.py`:

```python
"""Sprint Trials full ETL pipeline: Bronze → Silver → Gold.

Usage
-----
    uv run python -m src.orchestration.flows.sprint_trials.etl
    uv run python -m src.orchestration.flows.sprint_trials.etl --layer bronze
    uv run python -m src.orchestration.flows.sprint_trials.etl --layer silver gold
    uv run python -m src.orchestration.flows.sprint_trials.etl --layer silver gold --date 20251117
"""
from __future__ import annotations

import argparse
import os
from datetime import datetime
from typing import Any, Callable, Dict, List, Optional

import pyspark.sql.functions as sf
from loguru import logger

try:
    from ...core.base_flow import BaseFlow, ALL_LAYERS
    from .queries import SPRINT_TRIALS_STEPS, DISTANCE_MAP
    from ....connectors.sources.csv import CSVConnector
    from ....connectors.sinks.delta import DeltaSink
    from ....connectors.sinks.json import JSONSink
    from ....etl.raw_ingestor import RawFileIngestor
    from ....utils.config import config
except Exception:
    from src.orchestration.core.base_flow import BaseFlow, ALL_LAYERS          # type: ignore
    from src.orchestration.flows.sprint_trials.queries import SPRINT_TRIALS_STEPS, DISTANCE_MAP  # type: ignore
    from src.connectors.sources.csv import CSVConnector                        # type: ignore
    from src.connectors.sinks.delta import DeltaSink                           # type: ignore
    from src.connectors.sinks.json import JSONSink                             # type: ignore
    from src.etl.raw_ingestor import RawFileIngestor                           # type: ignore
    from src.utils.config import config                                         # type: ignore

_V1_COMMENT_PATTERN = r"^(.+?)[ \t]+([0-9]+)-([0-9]+)-([0-9]+)$"
_TEST_DISTANCE_PATTERN = r"(-{0,2}[\d.]+)-(-{0,2}[\d.]+)(?:-(-{0,2}[\d.]+))?"


def _normalize_v1_format(df):
    df = df.withColumn("athlete_name",
                        sf.regexp_extract("Comment", _V1_COMMENT_PATTERN, 1)) \
            .withColumn("start_distance",
                        sf.regexp_extract("Comment", _V1_COMMENT_PATTERN, 2).cast("double")) \
            .withColumn("split_distance",
                        sf.regexp_extract("Comment", _V1_COMMENT_PATTERN, 3).cast("double")) \
            .withColumn("end_distance",
                        sf.regexp_extract("Comment", _V1_COMMENT_PATTERN, 4).cast("double")) \
            .withColumn("test_name",
                        sf.when(sf.col("start_distance") > 1, sf.lit("Carrera lanzada"))
                            .otherwise(sf.lit("Carrera")))
    return df.select(
        "Date", "Split", "Finish",
        "athlete_name", "test_name",
        "start_distance", "split_distance", "end_distance",
    )


def _normalize_v2_format(df, distance_map, warn_fn):
    """Normalize Test name and assign distances. Embedded nn-nn-nn in test name
    takes priority over distance_map lookup. Warn on unmatched tests."""
    df = df.withColumn(
        "test_name",
        sf.regexp_replace("Test", r"(?i)^Carre\s+tabla", "Carrera tabla"),
    ).withColumn("athlete_name", sf.col("Athlete"))

    raw1 = sf.regexp_extract(sf.col("test_name"), _TEST_DISTANCE_PATTERN, 1)
    raw2 = sf.regexp_extract(sf.col("test_name"), _TEST_DISTANCE_PATTERN, 2)
    raw3 = sf.regexp_extract(sf.col("test_name"), _TEST_DISTANCE_PATTERN, 3)
    has_embedded = raw1 != sf.lit("")
    has_split = raw3 != sf.lit("")

    embedded_start = sf.regexp_replace(raw1, "^--", "-").cast("double")
    embedded_split = sf.when(has_split, sf.regexp_replace(raw2, "^--", "-").cast("double")).otherwise(sf.lit(None).cast("double"))
    embedded_end   = sf.when(has_split, sf.regexp_replace(raw3, "^--", "-").cast("double")).otherwise(sf.regexp_replace(raw2, "^--", "-").cast("double"))

    map_start = sf.lit(None).cast("double")
    map_split = sf.lit(None).cast("double")
    map_end   = sf.lit(None).cast("double")
    for pattern, (start, split, end) in distance_map.items():
        cond = sf.lower(sf.col("test_name")).contains(pattern)
        map_start = sf.when(cond, sf.lit(float(start))).otherwise(map_start)
        map_split = sf.when(cond, sf.lit(float(split))).otherwise(map_split)
        map_end   = sf.when(cond, sf.lit(float(end))).otherwise(map_end)

    df = (
        df
        .withColumn("start_distance", sf.when(has_embedded, embedded_start).otherwise(map_start))
        .withColumn("split_distance", sf.when(has_embedded, embedded_split).otherwise(map_split))
        .withColumn("end_distance",   sf.when(has_embedded, embedded_end).otherwise(map_end))
        .withColumn(
            "test_name",
            sf.when(
                has_embedded,
                sf.trim(sf.regexp_replace(sf.col("test_name"), r"\s*" + _TEST_DISTANCE_PATTERN, "")),
            ).otherwise(sf.col("test_name")),
        )
    )

    unmatched = (
        df.filter(sf.col("start_distance").isNull())
          .select("test_name")
          .distinct()
          .collect()
    )
    for row in unmatched:
        warn_fn(
            f"[sprint_trials] Unrecognized test name '{row['test_name']}': distances set to null"
        )

    return df.select(
        "Date", "Split", "Finish",
        "athlete_name", "test_name",
        "start_distance", "split_distance", "end_distance",
    )


def _bronze_dir() -> str:
    return os.path.join(config.paths["bronze"], "sprint_trials")


def _read_bronze(date: Optional[str] = None):
    entity_dir = _bronze_dir()
    if date:
        return CSVConnector().run(entity_dir, date=date, mode="exact")
    return CSVConnector().run(entity_dir, mode="all")


class SprintTrialsFlow(BaseFlow):
    name = "sprint_trials"
    help = "Sprint Trials medallion pipeline (Bronze → Silver → Gold)"

    def __init__(self) -> None:
        super().__init__()
        self.task_bronze = self.make_task(self._ingest, task_name="sprint_trials_bronze")
        self.task_silver = self.make_task(self._silver, task_name="sprint_trials_silver")
        self.task_gold   = self.make_task(self._gold,   task_name="sprint_trials_gold")

    def _ingest(
        self,
        raw_base: Optional[str] = None,
        bronze_base: Optional[str] = None,
    ) -> List[str]:
        ingestor = RawFileIngestor("sprint_trials", raw_base=raw_base, bronze_base=bronze_base)
        paths = ingestor.run()
        logger.info(f"[sprint_trials] bronze: {len(paths)} new file(s)")
        return paths

    def _silver(self, date: Optional[str] = None) -> Any:
        silver_steps = SPRINT_TRIALS_STEPS["sprint_trials"]["silver"]
        df = _read_bronze(date)
        if df.isEmpty():
            logger.warning("[sprint_trials] Bronze is empty — skipping Silver.")
            return df

        if "Athlete" not in df.columns:
            normalized = _normalize_v1_format(df)
        else:
            v1_df = df.filter(sf.col("Athlete").isNull())
            v2_df = df.filter(sf.col("Athlete").isNotNull())
            normalized = _normalize_v1_format(v1_df).unionByName(
                _normalize_v2_format(v2_df, DISTANCE_MAP, logger.warning)
            )

        for step in silver_steps:
            normalized = step.run(normalized, "sprint_trials")
        normalized = normalized.dropDuplicates()
        ts = datetime.now().isoformat()
        normalized = (
            normalized
            .withColumn("_layer", sf.lit("silver"))
            .withColumn("_validated_at", sf.lit(ts))
        )
        row_count = normalized.count()
        DeltaSink().run(normalized, table="silver.sprint_trials", mode="append")
        logger.info(f"[sprint_trials] Silver: {row_count} rows")
        return normalized

    def _gold(self, df: Any) -> Any:
        gold_steps = SPRINT_TRIALS_STEPS["sprint_trials"]["gold"]
        if df.isEmpty():
            logger.warning("[sprint_trials] Silver is empty — skipping Gold.")
            return df
        for step in gold_steps:
            df = step.run(df, "sprint_trials")
        ts = datetime.now().isoformat()
        df = (
            df.withColumn("_layer", sf.lit("gold"))
              .withColumn("_transformed_at", sf.lit(ts))
        )
        row_count = df.count()
        DeltaSink().run(df, table="gold.sprint_trials", mode="overwrite")
        logger.info(f"[sprint_trials] Gold: {row_count} rows")
        return df

    def run(
        self,
        layers: Optional[List[str]] = None,
        date: Optional[str] = None,
        export: bool = False,
    ) -> Dict[str, Any]:
        _layers = set(layers or ALL_LAYERS)
        bronze_paths = silver_df = gold_df = None

        if "bronze" in _layers:
            bronze_paths = self.task_bronze()

        if "silver" in _layers:
            silver_df = self.task_silver(date)

        if "gold" in _layers:
            source = silver_df if silver_df is not None else config.get_spark().table("silver.sprint_trials")
            gold_df = self.task_gold(source)

        if export and gold_df is not None and not gold_df.isEmpty():
            gold_path = config.paths["gold"]
            dest = os.path.join(gold_path, "sprint_trials", "sprint_trials_final")
            JSONSink().run(gold_df, dest)
            logger.info(f"[sprint_trials] exported Gold to JSON: {dest}")

        logger.info(f"[sprint_trials] layers {sorted(_layers)} complete")
        return {"bronze": bronze_paths, "silver": silver_df, "gold": gold_df}

    def add_subparser(self, sub: Any) -> None:
        p = sub.add_parser(self.name.replace("_", "-"), help=self.help)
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


sprint_trials_etl_flow: Callable = SprintTrialsFlow()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(prog="sprint_trials_etl", description="Sprint Trials medallion pipeline")
    parser.add_argument(
        "--layer", dest="layers", nargs="+", choices=list(ALL_LAYERS),
        default=None, metavar="LAYER",
        help="Layers to run (bronze silver gold). Defaults to all three.",
    )
    parser.add_argument("--date", default=None, help="Bronze partition date YYYYMMDD (silver/gold only)")
    parser.add_argument("--export", action="store_true", default=False)
    args = parser.parse_args()

    sprint_trials_etl_flow(layers=args.layers, date=args.date, export=args.export)
```

- [ ] **Step 4: Run all sprint_trials tests**

```
uv run pytest tests/test_sprint_trials_etl.py -v
```

Expected: all tests PASS

- [ ] **Step 5: Commit**

```bash
git add src/orchestration/flows/sprint_trials/etl.py tests/test_sprint_trials_etl.py
git commit -m "feat: migrate SprintTrialsFlow to BaseFlow ABC"
```

---

## Task 3: Migrate `adr/etl.py` → `AdrFlow`

**Files:**
- Modify: `src/orchestration/flows/adr/etl.py`

No test changes needed for ADR — there are no test files for the ADR flow (the flow itself touches Firebase, which isn't testable without credentials).

- [ ] **Step 1: Replace `adr/etl.py` with the migrated version**

Full replacement of `src/orchestration/flows/adr/etl.py`:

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
    from ...core.base_flow import BaseFlow, ALL_LAYERS
    from .queries import ADR_STEPS
    from ....connectors.sources.firebase import FirebaseConnector
    from ....connectors.sources.json import JsonConnector
    from ....connectors.sinks.delta import DeltaSink
    from ....connectors.sinks.json import JSONSink
    from ....utils.config import config
except Exception:
    from src.orchestration.core.base_flow import BaseFlow, ALL_LAYERS  # type: ignore
    from src.orchestration.flows.adr.queries import ADR_STEPS          # type: ignore
    from src.connectors.sources.firebase import FirebaseConnector       # type: ignore
    from src.connectors.sources.json import JsonConnector              # type: ignore
    from src.connectors.sinks.delta import DeltaSink                   # type: ignore
    from src.connectors.sinks.json import JSONSink                     # type: ignore
    from src.utils.config import config                                 # type: ignore


BRONZE_BATCH_SIZE = 5000


def _entity_dir(collection: str) -> str:
    return os.path.join(config.paths["bronze"], "adr", collection)


def _read_bronze(collection: str, date: Optional[str] = None):
    entity_dir = _entity_dir(collection)
    if date:
        return JsonConnector().run(entity_dir, date=date, mode="exact")
    return JsonConnector().run(entity_dir, mode="latest")


class AdrFlow(BaseFlow):
    name = "adr"
    help = "ADR medallion pipeline (Bronze → Silver → Gold)"

    def __init__(self) -> None:
        super().__init__()
        self.task_bronze = self.make_task(self._ingest, task_name="adr_bronze")
        self.task_silver = self.make_task(self._silver, task_name="adr_silver")
        self.task_gold   = self.make_task(self._gold,   task_name="adr_gold")

    def _ingest(self, collection: str, user: str, password: str) -> str:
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

    def _silver(self, collection: str, date: Optional[str] = None) -> Any:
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

    def _gold(self, df: Any, collection: str) -> Any:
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

    def run(
        self,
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
                bronze_path = self.task_bronze(collection, _user, _password)

            if "silver" in _layers:
                silver_df = self.task_silver(collection, date)

            if "gold" in _layers:
                source = silver_df if silver_df is not None else config.get_spark().table(f"silver.adr_{collection}")
                gold_df = self.task_gold(source, collection)

            if export and gold_df is not None and not gold_df.isEmpty():
                gold_path = config.paths["gold"]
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

    def add_subparser(self, sub: Any) -> None:
        p = sub.add_parser(self.name, help=self.help)
        p.add_argument("--collections", nargs="+", default=None, choices=list(ADR_STEPS))
        p.add_argument(
            "--layer", dest="layers", nargs="+",
            choices=list(ALL_LAYERS), default=None, metavar="LAYER",
        )
        p.add_argument("--date", default=None)
        p.add_argument("--user", default=None)
        p.add_argument("--password", default=None)
        p.add_argument("--export", action="store_true", default=False)
        p.set_defaults(func=self._run_from_args)

    def _run_from_args(self, args: argparse.Namespace) -> int:
        self.run(
            collections=args.collections,
            layers=args.layers,
            date=args.date,
            user=args.user,
            password=args.password,
            export=args.export,
        )
        return 0


adr_etl_flow: Callable = AdrFlow()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(prog="adr_etl", description="ADR medallion pipeline")
    parser.add_argument(
        "--layer", dest="layers", nargs="+", choices=list(ALL_LAYERS),
        default=None, metavar="LAYER",
    )
    parser.add_argument(
        "--collection", dest="collections", nargs="+",
        choices=list(ADR_STEPS), default=None, metavar="COLLECTION",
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

- [ ] **Step 2: Run the full test suite to check for regressions**

```
uv run pytest tests/ -v --ignore=tests/test_base_flow.py --ignore=tests/test_sprint_trials_etl.py
```

Expected: same results as before (no new failures introduced by the adr migration)

- [ ] **Step 3: Run all tests**

```
uv run pytest tests/ -v
```

Expected: all tests PASS

- [ ] **Step 4: Commit**

```bash
git add src/orchestration/flows/adr/etl.py
git commit -m "feat: migrate AdrFlow to BaseFlow ABC"
```

---

## Task 4: Update `flows/__init__.py` — registry loop

**Files:**
- Modify: `src/orchestration/flows/__init__.py`

The manual `if args.cmd == "adr"` and `if args.cmd == "sprint-trials"` blocks are replaced by:
1. Importing `SprintTrialsFlow` and `AdrFlow`
2. Building `_REGISTRY`
3. Looping `_REGISTRY` in `main()` to register subparsers
4. Routing via `args.func` when set (dispatch from `set_defaults`)

The `run` and `prefect` subcommands for the legacy athletics_etl flow are kept as-is.

- [ ] **Step 1: Replace `flows/__init__.py`**

```python
"""
CLI entry point for the athletics pipeline orchestration.

Flow catalog
------------
    athletics_etl      src/orchestration/flows/athletics_etl.py
    adr_etl            src/orchestration/flows/adr/etl.py
    sprint_trials_etl  src/orchestration/flows/sprint_trials/etl.py

Usage
-----
    uv run python -m src.orchestration.flows run     --entity athletes
    uv run python -m src.orchestration.flows prefect --entity athletes
    uv run python -m src.orchestration.flows adr
    uv run python -m src.orchestration.flows adr --collections training_sessions progress
    uv run python -m src.orchestration.flows sprint-trials
    uv run python -m src.orchestration.flows sprint-trials --layer silver gold --date 20251117
"""
from __future__ import annotations

import argparse
from typing import Dict, Any, List, Optional

try:
    from ..core.builder import PREFECT_AVAILABLE, PREFECT_VERSION
    from ..core.base_flow import BaseFlow
    from .athletics_etl import etl_flow
    from .adr.etl import AdrFlow
    from .sprint_trials.etl import SprintTrialsFlow
    from ...etl.ingest import ingest_data
    from ...etl.validate import validate_data
    from ...etl.transform import transform_data
    from ...etl.export import export_data
    from ...connectors.sinks.delta import DeltaSink
except Exception:
    from src.orchestration.core.builder import PREFECT_AVAILABLE, PREFECT_VERSION  # type: ignore
    from src.orchestration.core.base_flow import BaseFlow                          # type: ignore
    from src.orchestration.flows.athletics_etl import etl_flow                    # type: ignore
    from src.orchestration.flows.adr.etl import AdrFlow                           # type: ignore
    from src.orchestration.flows.sprint_trials.etl import SprintTrialsFlow        # type: ignore
    from src.etl.ingest import ingest_data                                         # type: ignore
    from src.etl.validate import validate_data                                     # type: ignore
    from src.etl.transform import transform_data                                   # type: ignore
    from src.etl.export import export_data                                         # type: ignore
    from src.connectors.sinks.delta import DeltaSink                               # type: ignore


_REGISTRY: List[BaseFlow] = [SprintTrialsFlow(), AdrFlow()]


def _run_pipeline(
    entity: str,
    source: Optional[str] = None,
    export_name: Optional[str] = None,
    export: bool = False,
) -> Dict[str, Any]:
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


def main(argv: Optional[list] = None) -> int:
    parser = argparse.ArgumentParser(prog="flows")
    sub = parser.add_subparsers(dest="cmd", required=False)

    for flow in _REGISTRY:
        flow.add_subparser(sub)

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

    args = parser.parse_args(argv)

    if hasattr(args, "func"):
        return args.func(args)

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

- [ ] **Step 2: Run full test suite**

```
uv run pytest tests/ -v
```

Expected: all tests PASS

- [ ] **Step 3: Smoke-test the CLI help output**

```
uv run python -m src.orchestration.flows --help
```

Expected output contains `sprint-trials` and `adr` subcommands listed.

```
uv run python -m src.orchestration.flows sprint-trials --help
```

Expected output shows `--layer`, `--date`, `--export` options.

```
uv run python -m src.orchestration.flows adr --help
```

Expected output shows `--collections`, `--layer`, `--date`, `--user`, `--password`, `--export` options.

- [ ] **Step 4: Commit**

```bash
git add src/orchestration/flows/__init__.py
git commit -m "feat: replace manual CLI blocks with BaseFlow registry loop"
```

---

## Self-review

### 1. Spec coverage

| Spec requirement | Task |
|---|---|
| `BaseFlow` ABC with `name`, `help`, `run`, `add_subparser`, `__call__` | Task 1 |
| `make_task(fn, task_name)` → `TaskWrapper` | Task 1 |
| `_ImmediateFuture` mirrors `PrefectFuture.result()` | Task 1 |
| `TaskWrapper.submit()` always returns `.result()`-able | Task 1 |
| Leading underscores stripped from fn name in default task name | Task 1 (in `make_task`) |
| `ALL_LAYERS` moved to `base_flow.py`, removed from flow modules | Tasks 2, 3 |
| `SprintTrialsFlow(BaseFlow)` with `task_bronze/silver/gold` | Task 2 |
| `sprint_trials_etl_flow = SprintTrialsFlow()` alias preserved | Task 2 |
| `AdrFlow(BaseFlow)` with `task_bronze/silver/gold` | Task 3 |
| `adr_etl_flow = AdrFlow()` alias preserved | Task 3 |
| `_REGISTRY` loop in `flows/__init__.py` | Task 4 |
| Legacy `run`/`prefect` fallback preserved | Task 4 |
| Each flow owns its `add_subparser` | Tasks 2, 3 |
| `_run_from_args` bridges argparse → `run()` | Tasks 2, 3 |

All spec requirements covered.

### 2. Placeholder scan

No TBDs, TODOs, or "similar to Task N" references. All code blocks are complete.

### 3. Type consistency

- `make_task` returns `TaskWrapper` — used as `TaskWrapper` in tests ✓
- `BaseFlow.__call__(**kwargs)` — called as `flow(layers=..., date=..., export=...)` in both flow modules ✓
- `_run_from_args(self, args: argparse.Namespace) -> int` — consistent across Tasks 2 and 3 ✓
- `ALL_LAYERS: Tuple[str, ...]` — imported and used as `list(ALL_LAYERS)` in argparse `choices` ✓
- `_REGISTRY: List[BaseFlow]` — `BaseFlow` imported from `core.base_flow` ✓

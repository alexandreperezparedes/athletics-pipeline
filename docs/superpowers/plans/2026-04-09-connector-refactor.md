# Connector Refactor: Native Format Output + Generic Sink Partitioning

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Refactor API source connectors to return native `List[Dict]` instead of Spark DataFrames, add generic Hive-style partitioning to file sinks, and update the ADR flow so bronze writes JSONL directly and silver reads from file.

**Architecture:** `RestApiConnector.run()` drops the Spark conversion and returns `List[Dict]`. `SinkConnector` gains a `_resolve_path` helper that inserts `key=value/` partition segments into any file path, with today's date as the default. `JSONSink` gains a `List[Dict]` write path and uses `_resolve_path`. The ADR bronze layer enriches records as plain dicts and writes via `JSONSink`; silver always reads from the written JSONL file.

**Tech Stack:** Python 3.11, PySpark 3.5.x, pytest, loguru, uv.

---

## File Map

| File | Action | Responsibility |
|------|--------|----------------|
| `src/connectors/sinks/base.py` | Modify | Add `_DEFAULT_PARTITIONS` sentinel, `_resolve_path` helper, `data: Any` type |
| `src/connectors/sinks/json.py` | Modify | Dual write path (`List[Dict]` / `DataFrame`), call `_resolve_path`, `ensure_dir` |
| `src/connectors/sources/base.py` | Modify | Return type annotation `Any` |
| `src/connectors/sources/rest_api.py` | Modify | `run()` returns `List[Dict]`, remove Spark conversion |
| `src/orchestration/adr_etl.py` | Modify | Bronze: enrich dicts + `JSONSink`; Silver: always reads from file; pipeline: remove in-memory handoff |
| `tests/test_connectors.py` | Modify | Tests for `_resolve_path`, `JSONSink` dual paths, `RestApiConnector` native output |

---

## Task 1: SinkConnector base — `_resolve_path` helper

**Files:**
- Modify: `src/connectors/sinks/base.py`
- Test: `tests/test_connectors.py`

- [ ] **Step 1: Write failing tests for `_resolve_path`**

Add to `tests/test_connectors.py`:

```python
from src.connectors.sinks.base import SinkConnector, _DEFAULT_PARTITIONS
from src.connectors.sinks import JSONSink


# Minimal concrete subclass for testing the base helper
class _StubSink(SinkConnector):
    def run(self, data, destination, partitions=_DEFAULT_PARTITIONS, **kwargs):
        return self._resolve_path(destination, partitions)


def test_resolve_path_no_partitions():
    assert _StubSink()._resolve_path("data/out.jsonl", None) == "data/out.jsonl"


def test_resolve_path_empty_partitions():
    assert _StubSink()._resolve_path("data/out.jsonl", {}) == "data/out.jsonl"


def test_resolve_path_single_partition():
    result = _StubSink()._resolve_path("data/out.jsonl", {"date": "20260409"})
    assert result == "data/date=20260409/out.jsonl"


def test_resolve_path_multiple_partitions():
    result = _StubSink()._resolve_path(
        "data/out.jsonl", {"entity": "athletes", "date": "20260409"}
    )
    assert result == "data/entity=athletes/date=20260409/out.jsonl"


def test_resolve_path_no_directory():
    result = _StubSink()._resolve_path("out.jsonl", {"date": "20260409"})
    assert result == "date=20260409/out.jsonl"
```

- [ ] **Step 2: Run tests to verify they fail**

```bash
uv run pytest tests/test_connectors.py::test_resolve_path_no_partitions tests/test_connectors.py::test_resolve_path_single_partition -v
```

Expected: `ImportError` or `AttributeError` — `_DEFAULT_PARTITIONS` and `_resolve_path` don't exist yet.

- [ ] **Step 3: Implement `_resolve_path` and `_DEFAULT_PARTITIONS` in `SinkConnector`**

Replace `src/connectors/sinks/base.py` with:

```python
import os
from abc import ABC, abstractmethod
from datetime import datetime
from typing import Any, Optional
from loguru import logger

_DEFAULT_PARTITIONS = object()


class SinkConnector(ABC):
    """
    Abstract base for sink connectors.

    Symmetric to SourceConnector: implementations write data to a destination
    and return the resolved destination path as a string.
    """

    def __init__(self):
        logger.info(f"Initializing sink: {self.__class__.__name__}.")

    @abstractmethod
    def run(self, data: Any, destination: str, **kwargs) -> str:
        """Write *data* to *destination*. Returns the resolved path."""

    def _resolve_path(self, destination: str, partitions: Optional[dict]) -> str:
        """Insert Hive-style partition segments into *destination*.

        Args:
            destination: Full file path, e.g. ``data/bronze/out.jsonl``.
            partitions:  Dict of ``{key: value}`` pairs. Each pair becomes a
                         ``key=value/`` directory segment inserted between the
                         destination directory and filename.
                         ``None`` or empty dict → destination unchanged.

        Returns:
            Resolved path with partition directories inserted.

        Example:
            >>> self._resolve_path("data/out.jsonl", {"date": "20260409"})
            'data/date=20260409/out.jsonl'
        """
        if not partitions:
            return destination
        directory, filename = os.path.split(destination)
        for key, value in partitions.items():
            directory = os.path.join(directory, f"{key}={value}")
        return os.path.join(directory, filename)
```

- [ ] **Step 4: Run tests to verify they pass**

```bash
uv run pytest tests/test_connectors.py::test_resolve_path_no_partitions tests/test_connectors.py::test_resolve_path_empty_partitions tests/test_connectors.py::test_resolve_path_single_partition tests/test_connectors.py::test_resolve_path_multiple_partitions tests/test_connectors.py::test_resolve_path_no_directory -v
```

Expected: all 5 PASS.

- [ ] **Step 5: Run full test suite to verify no regressions**

```bash
uv run pytest -v
```

Expected: all existing tests PASS.

- [ ] **Step 6: Commit**

```bash
git add src/connectors/sinks/base.py tests/test_connectors.py
git commit -m "feat(sinks): add _resolve_path helper and _DEFAULT_PARTITIONS sentinel to SinkConnector base"
```

---

## Task 2: JSONSink — partitioning + dual write path

**Files:**
- Modify: `src/connectors/sinks/json.py`
- Test: `tests/test_connectors.py`

- [ ] **Step 1: Write failing tests for JSONSink**

Add to `tests/test_connectors.py`:

```python
import json
import os
from datetime import datetime
from pathlib import Path
from src.connectors.sinks import JSONSink
from src.connectors.sinks.base import _DEFAULT_PARTITIONS


def test_json_sink_list_of_dicts_no_partition(tmp_path):
    records = [{"id": 1, "name": "Alice"}, {"id": 2, "name": "Bob"}]
    dest = str(tmp_path / "out.jsonl")
    path = JSONSink().run(records, dest, partitions=None)
    assert os.path.exists(path)
    lines = Path(path).read_text(encoding="utf-8").strip().splitlines()
    assert len(lines) == 2
    assert json.loads(lines[0]) == {"id": 1, "name": "Alice"}
    assert json.loads(lines[1]) == {"id": 2, "name": "Bob"}


def test_json_sink_list_of_dicts_with_partition(tmp_path):
    records = [{"id": 1}]
    dest = str(tmp_path / "out.jsonl")
    path = JSONSink().run(records, dest, partitions={"partition": "20260409"})
    assert "partition=20260409" in path
    assert os.path.exists(path)
    lines = Path(path).read_text(encoding="utf-8").strip().splitlines()
    assert json.loads(lines[0]) == {"id": 1}


def test_json_sink_default_partition_is_today(tmp_path):
    records = [{"id": 1}]
    dest = str(tmp_path / "out.jsonl")
    path = JSONSink().run(records, dest)
    today = datetime.now().strftime("%Y%m%d")
    assert f"date={today}" in path


def test_json_sink_creates_directory(tmp_path):
    records = [{"x": 1}]
    dest = str(tmp_path / "deep" / "nested" / "out.jsonl")
    path = JSONSink().run(records, dest, partitions=None)
    assert os.path.exists(path)
```

- [ ] **Step 2: Run tests to verify they fail**

```bash
uv run pytest tests/test_connectors.py::test_json_sink_list_of_dicts_no_partition tests/test_connectors.py::test_json_sink_default_partition_is_today -v
```

Expected: FAIL — `JSONSink.run()` doesn't accept `partitions` and doesn't handle `List[Dict]` yet.

- [ ] **Step 3: Implement the new JSONSink**

Replace `src/connectors/sinks/json.py` with:

```python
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
            data.toPandas().to_json(path, orient=orient, lines=lines, **kwargs)
            logger.info(f"JSONSink wrote {data.count()} records to {path}")

        return path
```

- [ ] **Step 4: Run new tests to verify they pass**

```bash
uv run pytest tests/test_connectors.py::test_json_sink_list_of_dicts_no_partition tests/test_connectors.py::test_json_sink_list_of_dicts_with_partition tests/test_connectors.py::test_json_sink_default_partition_is_today tests/test_connectors.py::test_json_sink_creates_directory -v
```

Expected: all 4 PASS.

- [ ] **Step 5: Run full test suite**

```bash
uv run pytest -v
```

Expected: all tests PASS.

- [ ] **Step 6: Commit**

```bash
git add src/connectors/sinks/json.py tests/test_connectors.py
git commit -m "feat(sinks): JSONSink supports List[Dict] input and Hive-style partitioning"
```

---

## Task 3: SourceConnector base — return type `Any`

**Files:**
- Modify: `src/connectors/sources/base.py`

This is an annotation-only change — no behaviour change, no new test needed.

- [ ] **Step 1: Update the return type annotation**

Replace `src/connectors/sources/base.py` with:

```python
from abc import ABC, abstractmethod
from typing import Any
from loguru import logger


class SourceConnector(ABC):
    """
    Abstract base for source connectors.

    Implementations must return data from `run()`. File-based connectors
    return a Spark DataFrame; API-based connectors return their native format
    (e.g. ``List[Dict]``).
    """

    def __init__(self):
        logger.info(f"Initializing connector: {self.__class__.__name__}.")

    @abstractmethod
    def run(self, source: str, **kwargs) -> Any:
        """Read data from *source* and return it in the connector's native format."""
        pass
```

- [ ] **Step 2: Run full test suite to verify nothing broke**

```bash
uv run pytest -v
```

Expected: all tests PASS.

- [ ] **Step 3: Commit**

```bash
git add src/connectors/sources/base.py
git commit -m "refactor(sources): relax SourceConnector.run() return type to Any"
```

---

## Task 4: RestApiConnector — `run()` returns `List[Dict]`

**Files:**
- Modify: `src/connectors/sources/rest_api.py`
- Test: `tests/test_connectors.py`

- [ ] **Step 1: Write failing test**

Add to `tests/test_connectors.py`:

```python
from src.connectors.sources.rest_api import RestApiConnector


class _StubRestApi(RestApiConnector):
    """Minimal concrete subclass for testing."""

    def authenticate(self) -> None:
        pass

    def fetch_records(self, source: str, **kwargs):
        return [{"id": 1, "value": "alpha"}, {"id": 2, "value": "beta"}]


def test_rest_api_run_returns_list_of_dicts():
    connector = _StubRestApi()
    result = connector.run("any_source")
    assert isinstance(result, list)
    assert len(result) == 2
    assert result[0] == {"id": 1, "value": "alpha"}


def test_rest_api_run_empty_source_returns_empty_list():
    class _EmptyApi(RestApiConnector):
        def authenticate(self): pass
        def fetch_records(self, source, **kwargs): return []

    result = _EmptyApi().run("empty")
    assert result == []
```

- [ ] **Step 2: Run tests to verify they fail**

```bash
uv run pytest tests/test_connectors.py::test_rest_api_run_returns_list_of_dicts tests/test_connectors.py::test_rest_api_run_empty_source_returns_empty_list -v
```

Expected: FAIL — `run()` currently returns a `DataFrame`, not a list.

- [ ] **Step 3: Implement the new `run()` in RestApiConnector**

Replace `src/connectors/sources/rest_api.py` with:

```python
"""Generic REST API connector base class."""
from abc import abstractmethod
from typing import Any, Dict, List

import requests
from loguru import logger

from .base import SourceConnector


class RestApiConnector(SourceConnector):
    """
    Generic base for REST API connectors.

    Subclasses must implement:
        - authenticate(): obtain credentials and configure self.session
        - fetch_records(source, **kwargs): return a list of flat dicts

    run() orchestrates: authenticate → fetch_records → return List[Dict].

    The `source` parameter in run()/fetch_records() is connector-specific:
    it may be an endpoint path, a collection name, a query, etc.
    """

    def __init__(self):
        super().__init__()
        self.session = requests.Session()
        self._authenticated: bool = False

    @abstractmethod
    def authenticate(self) -> None:
        """Obtain credentials and apply them to self.session (headers, params, etc.)."""

    @abstractmethod
    def fetch_records(self, source: str, **kwargs) -> List[Dict[str, Any]]:
        """
        Fetch records from the API.

        Args:
            source: connector-specific identifier (endpoint, collection, query, ...)
            **kwargs: additional options forwarded by the caller

        Returns:
            List of flat dicts.
        """

    def run(self, source: str, **kwargs) -> List[Dict[str, Any]]:
        if not self._authenticated:
            self.authenticate()
            self._authenticated = True

        records = self.fetch_records(source, **kwargs)
        if not records:
            logger.warning(f"No records returned from '{source}'")
        else:
            logger.info(f"Fetched {len(records)} record(s) from '{source}'")
        return records
```

- [ ] **Step 4: Run new tests to verify they pass**

```bash
uv run pytest tests/test_connectors.py::test_rest_api_run_returns_list_of_dicts tests/test_connectors.py::test_rest_api_run_empty_source_returns_empty_list -v
```

Expected: both PASS.

- [ ] **Step 5: Run full test suite**

```bash
uv run pytest -v
```

Expected: all tests PASS.

- [ ] **Step 6: Commit**

```bash
git add src/connectors/sources/rest_api.py tests/test_connectors.py
git commit -m "feat(sources): RestApiConnector.run() returns List[Dict] natively, drops Spark conversion"
```

---

## Task 5: ADR ETL flow refactor

**Files:**
- Modify: `src/orchestration/adr_etl.py`

This task has no unit tests (Firebase credentials required for integration). The changes are verified by inspecting the logic and running the existing test suite for regressions.

- [ ] **Step 1: Rewrite `_adr_bronze`**

In `src/orchestration/adr_etl.py`:

1. Remove the `_save_jsonl` function entirely (lines 69–76).
2. Add `JSONSink` to the imports block:

```python
from ..connectors.sinks.json import JSONSink
```

And in the fallback import block:
```python
from src.connectors.sinks.json import JSONSink  # type: ignore
```

3. Replace `_adr_bronze` with:

```python
def _adr_bronze(collection: str, user: str, password: str) -> str:
    """Fetch one Firestore collection → partitioned Bronze JSONL. Returns the written path."""
    connector = FirebaseConnector(user=user, password=password, project="adr")
    records = connector.run(collection)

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

    dest = os.path.join(_bronze_dir(), f"adr_{collection}_{now.strftime('%H%M%S')}.jsonl")
    path = JSONSink().run(records, dest, partitions={"partition": now.strftime("%Y%m%d")})
    return path
```

- [ ] **Step 2: Rewrite `_adr_silver` to always read from file**

Replace `_adr_silver` with:

```python
def _adr_silver(collection: str, date: Optional[str] = None) -> Any:
    """Read bronze JSONL → apply Silver ETL → write managed Delta table."""
    query = ADR_QUERIES[collection]
    df = _read_bronze(collection, date)
    clean_df = apply_silver_etl(df, query)
    DeltaSink().run(clean_df, table=f"silver.adr_{collection}", mode="overwrite")
    return clean_df
```

- [ ] **Step 3: Update `_adr_pipeline` to remove in-memory bronze→silver handoff**

Replace the `for collection in _collections:` loop body in `_adr_pipeline` with:

```python
    for collection in _collections:
        bronze_path = silver_df = gold_df = None

        if "bronze" in _layers:
            bronze_path = _t_bronze(collection, _user, _password)

        if "silver" in _layers:
            silver_df = _t_silver(collection, date)

        if "gold" in _layers:
            source = silver_df if silver_df is not None else config.get_spark().table(f"silver.adr_{collection}")
            gold_df = _t_gold(source, collection)

        results[collection] = {
            "bronze": bronze_path,
            "silver": silver_df,
            "gold":   gold_df,
        }
        logger.info(f"[{collection}] layers {sorted(_layers)} complete")
```

- [ ] **Step 4: Update the task wrappers**

The `_t_silver` wrapper wraps `_adr_silver`. Its signature changed from `(df, collection)` to `(collection, date=None)`. No change needed to `_wrap_as_task` itself — it's a transparent wrapper. Verify the three wrapper lines match the updated function names:

```python
_t_bronze = _wrap_as_task(_adr_bronze, name="adr_bronze")
_t_silver = _wrap_as_task(_adr_silver, name="adr_silver")
_t_gold   = _wrap_as_task(_adr_gold,   name="adr_gold")
```

These are unchanged.

- [ ] **Step 5: Remove the `sf` import if no longer used**

After removing `_save_jsonl` and the `.withColumn()` calls in `_adr_bronze`, `pyspark.sql.functions` is no longer needed in this file. Remove:

```python
import pyspark.sql.functions as sf
```

- [ ] **Step 6: Run full test suite to verify no regressions**

```bash
uv run pytest -v
```

Expected: all tests PASS.

- [ ] **Step 7: Commit**

```bash
git add src/orchestration/adr_etl.py
git commit -m "refactor(adr_etl): bronze writes JSONL via JSONSink, silver always reads from file"
```

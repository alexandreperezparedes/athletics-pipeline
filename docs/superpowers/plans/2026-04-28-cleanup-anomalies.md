# Cleanup Anomalies & Schema-as-Data Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Resolve 28 anomalies, discrepancies, and duplicated structures detected across the codebase. Introduce a SQL-DDL schema-as-data file as the single source of truth for silver+gold table structure. Strip `_ingest_timestamp` from silver. Tighten DeltaSink to fail loud on schema drift.

**Architecture:** Six phases ordered by blast radius — Phase 1 deletes dead code, Phase 2 fixes runtime bugs, Phase 3 unifies inconsistent surfaces, Phase 4 introduces the DDL contract and removes DeltaSink's create/overwriteSchema responsibilities, Phase 5 refactors step code, Phase 6 verifies and updates docs.

**Tech Stack:** PySpark 3.5.x, Delta Lake 3.2.x, Hive metastore (Derby), Prefect 3.x (optional), `pytest`, `loguru`. Python 3.11.

**Source report:** session conversation, 2026-04-28 — 28 issues catalogued.

**Branch:** `feat/cleanup-anomalies` (already created off `main`).

---

## File structure

### New files

| Path | Responsibility |
|---|---|
| `src/orchestration/ddl/tables.py` | `SILVER_TABLES`, `GOLD_TABLES` — SQL column-list strings keyed by `schema.table_name`. Single source of truth for the warehouse contract. |
| `tests/test_ddl_tables.py` | DDL declarations parse, all referenced tables exist post-init, evolution diff is consistent. |

### Modified files

| Path | Changes |
|---|---|
| `src/connectors/sinks/delta.py` | Remove `CREATE DATABASE`, `CREATE TABLE IF NOT EXISTS`, and `option("overwriteSchema", "true")`. Switch path-based + table-based writes to `df.write.format("delta").mode(mode).saveAsTable(table)`. Add helpful error message on `TABLE_OR_VIEW_NOT_FOUND`. Drop `df.count()` log call. |
| `src/connectors/sinks/__init__.py` | Remove `get_sink` factory + `_SINKS` dict. Keep `_DEFAULT_PARTITIONS` re-export. |
| `src/connectors/sources/__init__.py` | Remove `get_connector` factory + `_CONNECTORS` dict + `APIConnector` re-export. |
| `src/connectors/__init__.py` | Drop `get_connector`, `get_sink`, `RestApiConnector` from public surface. Keep concrete connectors. |
| `src/connectors/sources/api.py` | **Delete file** (`APIConnector` unused). |
| `src/connectors/sources/csv.py` | Single-file branch and directory branch both add `_source_file` + `_ingest_timestamp`. Guard empty-file-list crash in directory branch. |
| `src/connectors/sources/base.py` | Demote constructor `logger.info(...)` to `logger.debug(...)`. |
| `src/connectors/sources/firebase.py` | (no change — keep hardcoded api_key per user instruction; web-tier API key, real auth via user/password). |
| `src/etl/raw_ingestor.py` | Replace `_count_rows` with `os.path.getsize(path)` → log column renamed `byte_size` (LongType). Drop the `try/except ImportError` shim. |
| `src/etl/steps.py` | Replace `LookupStep`'s Python UDF with native Spark expression for `normalize_name` (still importing `normalize_name` for non-Spark callers, but lookup join uses the SQL form). |
| `src/orchestration/core/builder.py` | (no change) |
| `src/orchestration/core/base_flow.py` | Drop `try/except ImportError` shim. |
| `src/orchestration/ddl/__init__.py` | Module docstring updated to point to `tables.py` as the schema source. |
| `src/orchestration/ddl/__main__.py` | Same dispatch (`--evolution`, `--reset`, default → init). Default branch now runs an `init` module that reads `tables.py`. |
| `src/orchestration/ddl/silver.py` | Replaced with a generic init that iterates `SILVER_TABLES` and runs `CREATE TABLE IF NOT EXISTS`. Same effective entry point but driven by `tables.py`. |
| `src/orchestration/ddl/gold.py` | Same as silver but for `GOLD_TABLES`. |
| `src/orchestration/ddl/schemas.py` | **Delete file** (dead code). |
| `src/orchestration/ddl/evolution.py` | Keep `CHANGES` list. Document the rule that `tables.py` edits must be paired with a `CHANGES` entry. Drop the `try/except ImportError` shim. |
| `src/orchestration/ddl/reset.py` | Drop the `try/except ImportError` shim. |
| `src/orchestration/flows/athletes/etl.py` | Add `if __name__ == "__main__":` parser block. Drop `athletes_etl_flow = AthletesFlow()` module-level singleton. Drop `try/except ImportError` shims. Refactor `_explode_aliases` into composable `Step` instances. Append a `SelectStep` to the silver pipeline so the schema matches `tables.py` and drops `_ingest_timestamp`. |
| `src/orchestration/flows/athletes/queries.py` | Restore `silver` step list (whitelist `SelectStep`). Replace gold `CastStep` with `CastStep` + final `SelectStep` so gold projects only the dim columns. Drop `try/except ImportError` shim. |
| `src/orchestration/flows/sprint_trials/etl.py` | Drop module-level singleton + import shim. Switch silver write `mode="append"` → `mode="overwrite"`. Pass explicit `sep=","` to `_read_bronze`. |
| `src/orchestration/flows/sprint_trials/queries.py` | Drop `try/except ImportError` shim. Add a final `SelectStep` to silver to drop `_ingest_timestamp` and pin schema. Gold already drops `_updated_at`. |
| `src/orchestration/flows/adr/etl.py` | Drop module-level singleton + import shim. |
| `src/orchestration/flows/adr/queries.py` | Inline a per-collection `LookupStep` (drop the shared `_LOOKUP_ATHLETE` singleton). Fix the `encoder_sessions.silver.SelectStep` phantom-column bug (`rep`/`set_number` → `global_rep`/`set_rep_label`). Drop `_ingest_timestamp` from `encoder_sessions` and `jumping_sessions` `SelectStep` lists. Add `_ingest_timestamp` to `progress`/`velocity_profiles` silver `DropStep`. Change every gold `DropStep(["_ingest_timestamp", "_updated_at"])` → `DropStep(["_updated_at"])`. Drop `try/except ImportError` shim. |
| `src/orchestration/flows/__init__.py` | Drop `try/except ImportError` shim. |
| `src/orchestration/flows/__main__.py` | (no change) |
| `src/utils/config.py` | Delete `AppConfig.load_from_yaml`. |
| `configs/config.yaml` | Delete the `export:` block. |
| `CLAUDE.md` | Replace "unknown names silently fall back to CSV" line. Document `tables.py` as the warehouse contract. Update silver-meta rule (only `_updated_at`, not `_ingest_timestamp`). |
| `tests/test_athletes_flow.py` | Update silver-shape assertions if they reference the old explode flow internals. |
| `tests/test_lookup_step.py` | Update if any assertion depends on UDF behavior; confirm native-Spark normalization parity. |
| `tests/test_connectors.py` | Drop tests for `get_connector`/`get_sink`/`APIConnector`. |

### Memory updates (after Phase 6)

| Path | Change |
|---|---|
| `~/.claude/projects/.../memory/feedback_keep_ingest_timestamp.md` | Rewrite: silver keeps **only `_updated_at`**, no `_ingest_timestamp`. Gold has no pipeline-meta. |

---

## Phase 1 — Dead code removal

### Task 1.1: Delete `ddl/schemas.py`

**Files:**
- Delete: `src/orchestration/ddl/schemas.py`

- [ ] **Step 1: Verify no imports**

```bash
git grep -n "from .*ddl.schemas\|import.*schemas" src/ tests/
```

Expected output: no matches (the only `schemas` hit is in `src/etl/steps.py` for pyspark types — unrelated).

- [ ] **Step 2: Delete the file**

```bash
git rm src/orchestration/ddl/schemas.py
```

- [ ] **Step 3: Run tests**

```bash
uv run pytest -x
```

Expected: all pass.

- [ ] **Step 4: Commit**

```bash
git commit -m "chore(ddl): remove unused schemas.py"
```

### Task 1.2: Remove `AppConfig.load_from_yaml` and `export:` config

**Files:**
- Modify: `src/utils/config.py`
- Modify: `configs/config.yaml`

- [ ] **Step 1: Confirm no callers**

```bash
git grep -n "load_from_yaml\|export.formats\|export\.formats" src/ tests/
```

Expected output: matches only inside `src/utils/config.py` (definition) and the YAML itself.

- [ ] **Step 2: Delete the method**

In `src/utils/config.py`, delete lines 68–75 (the `load_from_yaml` method).

- [ ] **Step 3: Delete the YAML block**

In `configs/config.yaml`, delete lines 20–26 (the `# Export settings` comment and `export:` block).

- [ ] **Step 4: Run tests**

```bash
uv run pytest -x
```

Expected: all pass.

- [ ] **Step 5: Commit**

```bash
git add src/utils/config.py configs/config.yaml
git commit -m "chore(config): drop unused load_from_yaml + export.formats"
```

### Task 1.3: Delete connector factories and `APIConnector`

**Files:**
- Delete: `src/connectors/sources/api.py`
- Modify: `src/connectors/sources/__init__.py`
- Modify: `src/connectors/sinks/__init__.py`
- Modify: `src/connectors/__init__.py`
- Modify: `tests/test_connectors.py`

- [ ] **Step 1: Confirm `APIConnector` and factories are not used outside the registries**

```bash
git grep -n "APIConnector\|get_connector\|get_sink" src/ tests/
```

Expected output: hits only in the `__init__.py` files, `tests/test_connectors.py` factory tests, and `api.py` itself.

- [ ] **Step 2: Delete `api.py`**

```bash
git rm src/connectors/sources/api.py
```

- [ ] **Step 3: Rewrite `src/connectors/sources/__init__.py`**

```python
from .base import SourceConnector
from .csv import CSVConnector
from .excel import ExcelConnector
from .delta import DeltaConnector
from .json import JsonConnector
from .rest_api import RestApiConnector
from .firebase import FirebaseConnector

__all__ = [
    "SourceConnector",
    "CSVConnector",
    "ExcelConnector",
    "DeltaConnector",
    "JsonConnector",
    "RestApiConnector",
    "FirebaseConnector",
]
```

- [ ] **Step 4: Rewrite `src/connectors/sinks/__init__.py`**

```python
from .base import SinkConnector, _DEFAULT_PARTITIONS
from .csv import CSVSink
from .excel import ExcelSink
from .json import JSONSink
from .delta import DeltaSink

__all__ = [
    "SinkConnector",
    "CSVSink",
    "ExcelSink",
    "JSONSink",
    "DeltaSink",
    "_DEFAULT_PARTITIONS",
]
```

- [ ] **Step 5: Update `src/connectors/__init__.py`**

```python
from .sources import (
    SourceConnector,
    CSVConnector,
    ExcelConnector,
    DeltaConnector,
    JsonConnector,
    FirebaseConnector,
)
from .sinks import (
    SinkConnector,
    CSVSink,
    ExcelSink,
    JSONSink,
    DeltaSink,
)
```

- [ ] **Step 6: Strip factory tests from `tests/test_connectors.py`**

Delete every test function that exercises `get_connector`, `get_sink`, or `APIConnector`. Keep tests for concrete connectors (CSV, Excel, JSON, Delta, Firebase).

- [ ] **Step 7: Run tests**

```bash
uv run pytest tests/test_connectors.py -v
```

Expected: all remaining tests pass; no `ImportError`.

- [ ] **Step 8: Commit**

```bash
git add -A
git commit -m "refactor(connectors): drop unused factories + APIConnector"
```

### Task 1.4: Remove module-level flow singletons

**Files:**
- Modify: `src/orchestration/flows/athletes/etl.py:251`
- Modify: `src/orchestration/flows/sprint_trials/etl.py:233`
- Modify: `src/orchestration/flows/adr/etl.py:197`

- [ ] **Step 1: Delete the trailing `*_etl_flow` lines**

Remove:
- `athletes/etl.py`: line `athletes_etl_flow: Callable = AthletesFlow()`
- `sprint_trials/etl.py`: line `sprint_trials_etl_flow: Callable = SprintTrialsFlow()`
- `adr/etl.py`: line `adr_etl_flow: Callable = AdrFlow()`

- [ ] **Step 2: Update the `if __name__ == "__main__":` blocks**

In `sprint_trials/etl.py` and `adr/etl.py`, replace `*_etl_flow(...)` calls inside the `__main__` blocks with `XxxFlow()(...)`. Example for sprint_trials:

```python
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

    SprintTrialsFlow()(layers=args.layers, date=args.date, export=args.export)
```

Same pattern for ADR.

- [ ] **Step 3: Run tests**

```bash
uv run pytest -x
```

Expected: all pass.

- [ ] **Step 4: Commit**

```bash
git add -A
git commit -m "refactor(flows): drop module-level flow singletons"
```

### Task 1.5: Delete `try/except ImportError` import shims

**Files (all):**
- `src/etl/raw_ingestor.py`
- `src/orchestration/core/base_flow.py`
- `src/orchestration/ddl/silver.py`
- `src/orchestration/ddl/gold.py`
- `src/orchestration/ddl/evolution.py`
- `src/orchestration/ddl/reset.py`
- `src/orchestration/flows/__init__.py`
- `src/orchestration/flows/athletes/etl.py`
- `src/orchestration/flows/athletes/queries.py`
- `src/orchestration/flows/sprint_trials/etl.py`
- `src/orchestration/flows/sprint_trials/queries.py`
- `src/orchestration/flows/adr/etl.py`
- `src/orchestration/flows/adr/queries.py`

- [ ] **Step 1: Replace each `try/except ImportError` block with the relative-import branch only**

Pattern to remove (every file):

```python
try:
    from ....etl.steps import X
except Exception:
    from src.etl.steps import X  # type: ignore
```

Replace with:

```python
from ....etl.steps import X
```

Apply consistently across the 13 files listed.

- [ ] **Step 2: Run the full pipeline CLI smoke check**

```bash
uv run python -m src.orchestration.flows --help
uv run python -m src.orchestration.ddl --help
```

Expected: both commands print help, exit 0.

- [ ] **Step 3: Run tests**

```bash
uv run pytest -x
```

Expected: all pass.

- [ ] **Step 4: Commit**

```bash
git add -A
git commit -m "refactor: drop try/except ImportError shims"
```

---

## Phase 2 — Bug fixes

### Task 2.1: Fix `encoder_sessions` phantom `rep`/`set_number` columns

**Files:**
- Modify: `src/orchestration/flows/adr/queries.py:102-107`
- Test: `tests/test_adr_queries.py` (new)

The current `SelectStep` for `encoder_sessions.silver` references `"rep"` and `"set_number"`, but the upstream `ExplodeStep` produces `global_rep` and `set_rep_label`. Running silver against real bronze raises `AnalysisException: column 'rep' cannot be resolved`.

Decision (no user input needed): use the columns produced by the explode (`global_rep`, `set_rep_label`). Downstream consumers can derive `set_number = cast(split(set_rep_label, '\\.')[0] as int)` later if needed.

- [ ] **Step 1: Write the failing test**

Create `tests/test_adr_queries.py`:

```python
"""Tests for ADR_STEPS structure invariants."""
from src.orchestration.flows.adr.queries import ADR_STEPS
from src.etl.steps import SelectStep, ColumnSpec, ExplodeStep


def test_encoder_sessions_silver_select_columns_match_explode():
    """SelectStep must reference columns produced upstream — no phantoms."""
    silver_steps = ADR_STEPS["encoder_sessions"]["silver"]

    explode_step = next(s for s in silver_steps if isinstance(s, ExplodeStep))
    explode_outputs = {col.name for col in explode_step._columns}
    explode_outputs |= {"session_id", "session_name", "test_date", "_athlete_name"}

    select_step = next(s for s in silver_steps if isinstance(s, SelectStep))
    select_inputs = set(select_step._columns)

    missing = select_inputs - explode_outputs
    assert not missing, f"SelectStep references columns not produced upstream: {missing}"
```

- [ ] **Step 2: Run test to verify it fails**

```bash
uv run pytest tests/test_adr_queries.py::test_encoder_sessions_silver_select_columns_match_explode -v
```

Expected: FAIL with `SelectStep references columns not produced upstream: {'rep', 'set_number'}`.

- [ ] **Step 3: Fix the SelectStep**

In `src/orchestration/flows/adr/queries.py`, change `encoder_sessions.silver.SelectStep` from:

```python
SelectStep([
    "session_id", "session_name", "test_date",
    "_athlete_name", "_ingest_timestamp",
    "rep", "set_number", "vm", "vmp", "vmax", "rom", "one_rm",
    "power", "load", "exercise", "fatigue", "pct_1rm", "exercise_id",
]),
```

to:

```python
SelectStep([
    "session_id", "session_name", "test_date", "_athlete_name",
    "global_rep", "set_rep_label",
    "vm", "vmp", "vmax", "rom", "one_rm",
    "power", "load", "exercise", "fatigue", "pct_1rm", "exercise_id",
]),
```

(`_ingest_timestamp` removed per Phase 4 rule; we drop it now to make Phase 4 a clean DDL move.)

- [ ] **Step 4: Run test to verify it passes**

```bash
uv run pytest tests/test_adr_queries.py -v
```

Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add src/orchestration/flows/adr/queries.py tests/test_adr_queries.py
git commit -m "fix(adr): SelectStep references upstream columns, drop ingest meta"
```

### Task 2.2: Fix `RawFileIngestor._count_rows` OOM and CSV-only assumption

**Files:**
- Modify: `src/etl/raw_ingestor.py`

`_count_rows` reads the entire file via `f.readlines()` (OOM on large files) and assumes a CSV-style header (`len - 1`). Both assumptions break for JSONL ingestion paths and large files.

- [ ] **Step 1: Replace `_count_rows` with file-size**

In `src/etl/raw_ingestor.py`:

Change the column declaration in `_append_to_log` from:

```python
StructField("row_count", LongType(), True),
```

to:

```python
StructField("byte_size", LongType(), True),
```

In `run()`, replace:

```python
row_count = self._count_rows(dest)
log_entries.append({
    "source": self._source,
    ...
    "row_count": row_count,
})
```

with:

```python
byte_size = os.path.getsize(dest)
log_entries.append({
    "source": self._source,
    "file_name": file_path.name,
    "file_hash": file_hash,
    "ingested_at": datetime.now().isoformat(),
    "partition_date": partition_date,
    "byte_size": byte_size,
})
```

Delete the `_count_rows` method.

- [ ] **Step 2: Reset the ingestion log so the schema picks up the rename**

`bronze.raw_ingestion_log` is a Delta table created by the first ingest. Old rows have `row_count`; new rows would have `byte_size`. Delta will reject the schema-mismatched append. Add a one-shot `ALTER TABLE` entry to `evolution.py::CHANGES`:

```python
CHANGES = [
    ("bronze.raw_ingestion_log", "RENAME COLUMN row_count TO byte_size"),
]
```

(The user runs `uv run python -m src.orchestration.ddl --evolution` once. After Phase 4 lands, this entry can be removed since `tables.py` will declare the table from scratch.)

- [ ] **Step 3: Run tests**

```bash
uv run pytest tests/test_raw_ingestor.py -v
```

Expected: any tests that asserted the column name `row_count` need updating. Update the assertion to `byte_size`.

- [ ] **Step 4: Commit**

```bash
git add src/etl/raw_ingestor.py src/orchestration/ddl/evolution.py tests/test_raw_ingestor.py
git commit -m "fix(raw_ingestor): use byte_size instead of OOM-prone row_count"
```

### Task 2.3: Guard `CSVConnector` directory branch against empty file lists

**Files:**
- Modify: `src/connectors/sources/csv.py`
- Test: `tests/test_connectors.py`

- [ ] **Step 1: Write failing test**

In `tests/test_connectors.py` add:

```python
def test_csv_connector_empty_partition_raises(tmp_path):
    from src.connectors.sources.csv import CSVConnector
    partition = tmp_path / "partition=20260101"
    partition.mkdir(parents=True)
    with pytest.raises(FileNotFoundError, match="No CSV files"):
        CSVConnector().run(str(tmp_path), mode="latest")
```

- [ ] **Step 2: Run test to verify it fails**

```bash
uv run pytest tests/test_connectors.py::test_csv_connector_empty_partition_raises -v
```

Expected: FAIL with `IndexError`.

- [ ] **Step 3: Fix the connector**

In `src/connectors/sources/csv.py`, in the directory branch after building the `files` list, add:

```python
if not files:
    raise FileNotFoundError(f"No CSV files in partition(s): {partition_dirs}")
```

Place it before `dfs = []`.

- [ ] **Step 4: Run test to verify it passes**

```bash
uv run pytest tests/test_connectors.py::test_csv_connector_empty_partition_raises -v
```

Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add src/connectors/sources/csv.py tests/test_connectors.py
git commit -m "fix(csv): guard empty-partition crash"
```

### Task 2.4: `CSVConnector` directory branch attaches `_source_file`

**Files:**
- Modify: `src/connectors/sources/csv.py`

- [ ] **Step 1: Write failing test**

In `tests/test_connectors.py` add:

```python
def test_csv_connector_directory_attaches_source_file(tmp_path):
    from src.connectors.sources.csv import CSVConnector
    partition = tmp_path / "partition=20260101"
    partition.mkdir(parents=True)
    (partition / "a.csv").write_text("col1,col2\n1,2\n", encoding="utf-8")
    (partition / "b.csv").write_text("col1,col2\n3,4\n", encoding="utf-8")
    df = CSVConnector().run(str(tmp_path), mode="latest")
    assert "_source_file" in df.columns
    files_in_df = {row["_source_file"] for row in df.collect()}
    assert files_in_df == {"a.csv", "b.csv"}
```

- [ ] **Step 2: Run test to verify it fails**

```bash
uv run pytest tests/test_connectors.py::test_csv_connector_directory_attaches_source_file -v
```

Expected: FAIL with `'_source_file' not in df.columns`.

- [ ] **Step 3: Fix the connector**

In `src/connectors/sources/csv.py`, change the directory branch loop from:

```python
dfs = []
for file_path in files:
    file_df = read_opts.csv(file_path)
    file_df = file_df.toDF(*[c.strip() for c in file_df.columns])
    dfs.append(file_df)
```

to:

```python
dfs = []
for file_path in files:
    file_df = read_opts.csv(file_path)
    file_df = file_df.toDF(*[c.strip() for c in file_df.columns])
    file_df = file_df.withColumn("_source_file", sf.lit(os.path.basename(file_path)))
    dfs.append(file_df)
```

- [ ] **Step 4: Run test to verify it passes**

```bash
uv run pytest tests/test_connectors.py::test_csv_connector_directory_attaches_source_file -v
```

Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add src/connectors/sources/csv.py tests/test_connectors.py
git commit -m "fix(csv): directory branch attaches _source_file metadata"
```

---

## Phase 3 — Consistency fixes

### Task 3.1: Add `__main__` block to `athletes/etl.py`

**Files:**
- Modify: `src/orchestration/flows/athletes/etl.py`

- [ ] **Step 1: Append `if __name__ == "__main__":` block**

At the end of `src/orchestration/flows/athletes/etl.py`, after the `Dependant` wiring, append:

```python
if __name__ == "__main__":
    parser = argparse.ArgumentParser(prog="athletes_etl", description="Athletes dimension pipeline")
    parser.add_argument(
        "--layer", dest="layers", nargs="+", choices=list(ALL_LAYERS),
        default=None, metavar="LAYER",
        help="Layers to run (bronze silver gold). Defaults to all three.",
    )
    parser.add_argument("--date", default=None, help="Bronze partition date YYYYMMDD")
    parser.add_argument("--export", action="store_true", default=False)
    args = parser.parse_args()

    AthletesFlow()(layers=args.layers, date=args.date, export=args.export)
```

- [ ] **Step 2: Smoke test**

```bash
uv run python -m src.orchestration.flows.athletes.etl --help
```

Expected: argparse help output, exit 0.

- [ ] **Step 3: Commit**

```bash
git add src/orchestration/flows/athletes/etl.py
git commit -m "feat(athletes): add __main__ block parity with other flows"
```

### Task 3.2: Module docstrings in flow `__init__.py`

**Files:**
- Modify: `src/orchestration/flows/sprint_trials/__init__.py`
- Modify: `src/orchestration/flows/adr/__init__.py`
- Modify: `src/orchestration/core/__init__.py`

- [ ] **Step 1: Add 1-line docstrings**

`src/orchestration/flows/sprint_trials/__init__.py`:

```python
"""Sprint trials medallion pipeline."""
```

`src/orchestration/flows/adr/__init__.py`:

```python
"""ADR (Firebase Firestore) medallion pipeline."""
```

`src/orchestration/core/__init__.py`:

```python
"""Flow core: BaseFlow ABC + Prefect-conditional builder."""
```

- [ ] **Step 2: Commit**

```bash
git add src/orchestration/flows/sprint_trials/__init__.py src/orchestration/flows/adr/__init__.py src/orchestration/core/__init__.py
git commit -m "docs: module docstrings in flow + core packages"
```

### Task 3.3: Demote `SourceConnector` constructor log to debug

**Files:**
- Modify: `src/connectors/sources/base.py:19`

- [ ] **Step 1: Change log level**

Change:

```python
def __init__(self):
    logger.info(f"Initializing connector: {self.__class__.__name__}.")
```

to:

```python
def __init__(self):
    logger.debug(f"Initializing connector: {self.__class__.__name__}.")
```

Same change in `src/connectors/sinks/base.py:18`:

```python
def __init__(self):
    logger.debug(f"Initializing sink: {self.__class__.__name__}.")
```

- [ ] **Step 2: Run tests**

```bash
uv run pytest -x
```

Expected: all pass (no test asserts on these log lines).

- [ ] **Step 3: Commit**

```bash
git add src/connectors/sources/base.py src/connectors/sinks/base.py
git commit -m "chore(connectors): demote constructor log to debug"
```

### Task 3.4: Inline per-collection `LookupStep` in ADR queries

**Files:**
- Modify: `src/orchestration/flows/adr/queries.py`

- [ ] **Step 1: Replace shared singleton with inline instances**

In `src/orchestration/flows/adr/queries.py`, delete the `_LOOKUP_ATHLETE = LookupStep(...)` module-level definition (lines 30-36). For each of the four collections in `ADR_STEPS`, replace the `_LOOKUP_ATHLETE` reference in the gold step list with a fresh `LookupStep(...)` call:

```python
LookupStep(
    target="silver.athletes",
    left_on="_athlete_name",
    right_on="alias_normalized",
    attach=["athlete_id"],
    on_miss="warn",
),
```

Apply to: `encoder_sessions.gold`, `jumping_sessions.gold`, `progress.gold`, `velocity_profiles.gold`.

- [ ] **Step 2: Run tests**

```bash
uv run pytest tests/test_adr_queries.py -v
```

Expected: PASS.

- [ ] **Step 3: Commit**

```bash
git add src/orchestration/flows/adr/queries.py
git commit -m "refactor(adr): inline LookupStep per collection (no shared singleton)"
```

### Task 3.5: Sprint trials silver → `mode="overwrite"`, explicit `sep=","`

**Files:**
- Modify: `src/orchestration/flows/sprint_trials/etl.py:127, 173`

- [ ] **Step 1: Switch silver write mode to overwrite**

In `src/orchestration/flows/sprint_trials/etl.py:173`:

```python
DeltaSink().run(normalized, table="silver.sprint_trials", mode="append")
```

→

```python
DeltaSink().run(normalized, table="silver.sprint_trials", mode="overwrite")
```

- [ ] **Step 2: Pass explicit `sep=","` in `_read_bronze`**

Change `_read_bronze`:

```python
def _read_bronze(date: Optional[str] = None):
    entity_dir = os.path.join(_bronze_dir(), "sprint_trials")
    if date:
        return CSVConnector().run(entity_dir, date=date, mode="exact", sep=",")
    return CSVConnector().run(entity_dir, mode="all", sep=",")
```

- [ ] **Step 3: Run tests**

```bash
uv run pytest tests/test_sprint_trials_etl.py -v
```

Expected: any tests that asserted append-mode duplication need updating to assert single-pass overwrite.

- [ ] **Step 4: Commit**

```bash
git add src/orchestration/flows/sprint_trials/etl.py tests/test_sprint_trials_etl.py
git commit -m "refactor(sprint_trials): silver overwrite + explicit sep=,"
```

---

## Phase 4 — Schema-as-data DDL refactor

This phase is the largest. It introduces `tables.py` as the warehouse contract, removes DeltaSink's create/overwriteSchema responsibilities, and enforces silver-meta = `_updated_at` only.

### Task 4.1: Create `src/orchestration/ddl/tables.py`

**Files:**
- Create: `src/orchestration/ddl/tables.py`

- [ ] **Step 1: Write the schema registry**

Create `src/orchestration/ddl/tables.py`:

```python
"""Warehouse contract — SQL DDL for every silver and gold Delta table.

This module is the single source of truth for the schema of every table in
the silver and gold databases. The DDL package reads these dicts to:
  - Bootstrap empty tables on init (`python -m src.orchestration.ddl`).
  - Diff against the live catalog for schema evolution.

Bronze remains unstructured — files in `data/bronze/<source>/partition=*/`.

Editing rules:
  - Add/remove a column here → also append the corresponding ALTER TABLE
    statement to `CHANGES` in `evolution.py`. Run `--evolution` to apply.
  - After a `--reset`, `tables.py` alone is enough to rebuild the catalog;
    `CHANGES` only matters for live databases.
  - Silver tables carry only `_updated_at` as pipeline-meta. No
    `_ingest_timestamp`. Gold tables carry no pipeline-meta.
"""
from __future__ import annotations


SILVER_TABLES: dict[str, str] = {
    "silver.athletes": """
        athlete_id       INT     NOT NULL,
        alias            STRING  NOT NULL,
        alias_normalized STRING  NOT NULL,
        alias_source     STRING  NOT NULL,
        _updated_at      STRING  NOT NULL
    """,
    "silver.sprint_trials": """
        date           STRING,
        split_time     DOUBLE,
        finish_time    DOUBLE,
        athlete_name   STRING,
        test_name      STRING,
        start_distance DOUBLE,
        split_distance DOUBLE,
        end_distance   DOUBLE,
        _updated_at    STRING NOT NULL
    """,
    "silver.adr_encoder_sessions": """
        session_id      STRING,
        session_name    STRING,
        test_date       TIMESTAMP,
        _athlete_name   STRING,
        global_rep      INT,
        set_rep_label   STRING,
        vm              DOUBLE,
        vmp             DOUBLE,
        vmax            DOUBLE,
        rom             DOUBLE,
        one_rm          DOUBLE,
        power           DOUBLE,
        load            DOUBLE,
        exercise        STRING,
        fatigue         DOUBLE,
        pct_1rm         DOUBLE,
        exercise_id     STRING,
        _updated_at     STRING NOT NULL
    """,
    "silver.adr_jumping_sessions": """
        session_id       STRING,
        session_name     STRING,
        test_date        TIMESTAMP,
        _athlete_name    STRING,
        index            INT,
        jump_type        STRING,
        flight_time_ms   DOUBLE,
        height_cm        DOUBLE,
        contact_time_ms  DOUBLE,
        rsi              DOUBLE,
        box_height_cm    DOUBLE,
        load             DOUBLE,
        exercise         STRING,
        exercise_id      STRING,
        _updated_at      STRING NOT NULL
    """,
    "silver.adr_progress": """
        _doc_id         STRING,
        _athlete_name   STRING,
        current_1rm     DOUBLE,
        previous_1rm    DOUBLE,
        progression_1rm ARRAY<DOUBLE>,
        _updated_at     STRING NOT NULL
    """,
    "silver.adr_velocity_profiles": """
        _doc_id        STRING,
        _athlete_name  STRING,
        a              DOUBLE,
        b              DOUBLE,
        new_a          DOUBLE,
        new_b          DOUBLE,
        r2             DOUBLE,
        ref_velocity   DOUBLE,
        v100rm         DOUBLE,
        test_index     INT,
        load_kg        DOUBLE,
        velocity_ms    DOUBLE,
        pct_1rm        DOUBLE,
        power_w        DOUBLE,
        _updated_at    STRING NOT NULL
    """,
}


GOLD_TABLES: dict[str, str] = {
    "gold.athletes": """
        id            INT     NOT NULL,
        name_viz      STRING,
        full_name     STRING,
        name          STRING,
        lastname      STRING,
        gender_short  STRING,
        gender        STRING,
        year          INT,
        profile       STRING
    """,
    "gold.sprint_trials": """
        date                          STRING,
        split_time                    DOUBLE,
        finish_time                   DOUBLE,
        test_name                     STRING,
        start_distance                DOUBLE,
        split_distance                DOUBLE,
        end_distance                  DOUBLE,
        second_split_time             DOUBLE,
        first_segment_distance        DOUBLE,
        second_segment_distance       DOUBLE,
        total_distance                DOUBLE,
        velocity_split                DOUBLE,
        velocity_finish               DOUBLE,
        velocity_average              DOUBLE,
        acceleration                  DOUBLE,
        split_ratio                   DOUBLE,
        velocity_gain                 DOUBLE,
        velocity_gain_pct             DOUBLE,
        acceleration_from_rest_split  DOUBLE,
        acceleration_from_rest_full   DOUBLE,
        athlete_id                    INT
    """,
    "gold.adr_encoder_sessions": """
        session_id     STRING,
        session_name   STRING,
        test_date      TIMESTAMP,
        global_rep     INT,
        set_rep_label  STRING,
        vm             DOUBLE,
        vmp            DOUBLE,
        vmax           DOUBLE,
        rom            DOUBLE,
        one_rm         DOUBLE,
        power          DOUBLE,
        load           DOUBLE,
        exercise       STRING,
        fatigue        DOUBLE,
        pct_1rm        DOUBLE,
        exercise_id    STRING,
        athlete_id     INT
    """,
    "gold.adr_jumping_sessions": """
        session_id       STRING,
        session_name     STRING,
        test_date        TIMESTAMP,
        index            INT,
        jump_type        STRING,
        flight_time_ms   DOUBLE,
        height_cm        DOUBLE,
        contact_time_ms  DOUBLE,
        rsi              DOUBLE,
        box_height_cm    DOUBLE,
        load             DOUBLE,
        exercise         STRING,
        exercise_id      STRING,
        athlete_id       INT
    """,
    "gold.adr_progress": """
        _doc_id            STRING,
        current_1rm        DOUBLE,
        previous_1rm       DOUBLE,
        progression_1rm    ARRAY<DOUBLE>,
        improvement        DOUBLE,
        progression_points INT,
        first_value        DOUBLE,
        latest_value       DOUBLE,
        athlete_id         INT
    """,
    "gold.adr_velocity_profiles": """
        _doc_id         STRING,
        a               DOUBLE,
        b               DOUBLE,
        new_a           DOUBLE,
        new_b           DOUBLE,
        r2              DOUBLE,
        ref_velocity    DOUBLE,
        v100rm          DOUBLE,
        test_index      INT,
        load_kg         DOUBLE,
        velocity_ms     DOUBLE,
        pct_1rm         DOUBLE,
        power_w         DOUBLE,
        profile_quality STRING,
        est_1rm_kg      DOUBLE,
        athlete_id      INT
    """,
}


def all_tables() -> dict[str, str]:
    """Return SILVER_TABLES | GOLD_TABLES merged."""
    return {**SILVER_TABLES, **GOLD_TABLES}
```

- [ ] **Step 2: Smoke import**

```bash
uv run python -c "from src.orchestration.ddl.tables import SILVER_TABLES, GOLD_TABLES; print(len(SILVER_TABLES), len(GOLD_TABLES))"
```

Expected output: `6 6`.

- [ ] **Step 3: Commit**

```bash
git add src/orchestration/ddl/tables.py
git commit -m "feat(ddl): add tables.py SQL DDL registry as warehouse contract"
```

### Task 4.2: Rewire `silver.py` and `gold.py` to read `tables.py`

**Files:**
- Modify: `src/orchestration/ddl/silver.py`
- Modify: `src/orchestration/ddl/gold.py`

- [ ] **Step 1: Rewrite `silver.py`**

```python
"""DDL: bootstrap silver database + tables from tables.py."""
from pathlib import Path
from loguru import logger

from src.utils.config import config
from src.orchestration.ddl.tables import SILVER_TABLES

_PROJECT_ROOT = Path(__file__).resolve().parents[3]
_WAREHOUSE = (_PROJECT_ROOT / "data" / "warehouse").as_posix()

spark = config.get_spark()
spark.sql("CREATE DATABASE IF NOT EXISTS silver")

for full_name, columns in SILVER_TABLES.items():
    schema, table_name = full_name.split(".", 1)
    path = f"{_WAREHOUSE}/{schema}/{table_name}"
    spark.sql(
        f"CREATE TABLE IF NOT EXISTS {full_name} ({columns}) "
        f"USING DELTA LOCATION '{path}'"
    )
    logger.info(f"Table ready: {full_name}")
```

- [ ] **Step 2: Rewrite `gold.py`**

```python
"""DDL: bootstrap gold database + tables from tables.py."""
from pathlib import Path
from loguru import logger

from src.utils.config import config
from src.orchestration.ddl.tables import GOLD_TABLES

_PROJECT_ROOT = Path(__file__).resolve().parents[3]
_WAREHOUSE = (_PROJECT_ROOT / "data" / "warehouse").as_posix()

spark = config.get_spark()
spark.sql("CREATE DATABASE IF NOT EXISTS gold")

for full_name, columns in GOLD_TABLES.items():
    schema, table_name = full_name.split(".", 1)
    path = f"{_WAREHOUSE}/{schema}/{table_name}"
    spark.sql(
        f"CREATE TABLE IF NOT EXISTS {full_name} ({columns}) "
        f"USING DELTA LOCATION '{path}'"
    )
    logger.info(f"Table ready: {full_name}")
```

- [ ] **Step 3: Smoke run**

```bash
uv run python -m src.orchestration.ddl --reset
uv run python -m src.orchestration.ddl
```

Expected: silver + gold databases recreated, all 12 tables registered, no errors.

- [ ] **Step 4: Commit**

```bash
git add src/orchestration/ddl/silver.py src/orchestration/ddl/gold.py
git commit -m "feat(ddl): silver/gold read from tables.py"
```

### Task 4.3: Tighten `DeltaSink` — remove create/overwriteSchema, switch to `saveAsTable`

**Files:**
- Modify: `src/connectors/sinks/delta.py`

- [ ] **Step 1: Rewrite the sink**

```python
from pathlib import Path
from typing import List, Optional, Union
from pyspark.sql import DataFrame
from loguru import logger
from pyspark.sql.utils import AnalysisException

from .base import SinkConnector


class DeltaSink(SinkConnector):
    """Writes a Spark DataFrame as a Delta Lake table.

    Two modes:
    - Named table: ``table="schema.table_name"`` — written via saveAsTable.
                   The table must already exist (DDL is the unique creator).
    - Path: ``destination="/some/path"`` — direct path write. No catalog touch.

    Schema drift is rejected: this sink does NOT pass overwriteSchema=true.
    If the DataFrame schema doesn't match the registered table, the write
    fails. Run `python -m src.orchestration.ddl --evolution` to migrate.
    """

    def run(
        self,
        df: DataFrame,
        destination: Optional[str] = None,
        mode: str = "overwrite",
        partition_by: Optional[Union[str, List[str]]] = None,
        table: Optional[str] = None,
        **kwargs,
    ) -> str:
        if not destination and not table:
            raise ValueError("Provide either 'destination' (path) or 'table' (schema.name)")

        cols = [partition_by] if isinstance(partition_by, str) else list(partition_by or [])

        if table:
            writer = df.write.format("delta").mode(mode)
            if cols:
                writer = writer.partitionBy(cols)
            try:
                writer.saveAsTable(table)
            except AnalysisException as exc:
                if "TABLE_OR_VIEW_NOT_FOUND" in str(exc) or "Table or view not found" in str(exc):
                    raise RuntimeError(
                        f"DeltaSink: table '{table}' not found in catalog. "
                        f"Run `uv run python -m src.orchestration.ddl` to bootstrap it."
                    ) from exc
                raise
            logger.info(f"DeltaSink wrote to table {table}")
            return table

        writer = df.write.format("delta").mode(mode)
        if cols:
            writer = writer.partitionBy(cols)
        writer.save(destination)
        logger.info(f"DeltaSink wrote to {destination}")
        return destination
```

- [ ] **Step 2: Run tests**

```bash
uv run pytest -x
```

Expected: existing tests that exercise DeltaSink with a `table=` argument now require the DDL bootstrap to have run. Tests that depended on auto-creation will fail. Update affected fixtures: each test module that writes silver/gold should call `from src.orchestration.ddl import silver, gold` (or run the init module via runpy) in its setup.

- [ ] **Step 3: Commit**

```bash
git add src/connectors/sinks/delta.py
git commit -m "refactor(delta): saveAsTable + fail-loud on schema drift"
```

### Task 4.4: Strip `_ingest_timestamp` from silver pipelines

**Files:**
- Modify: `src/orchestration/flows/adr/queries.py` (already partially done in Task 2.1)
- Modify: `src/orchestration/flows/sprint_trials/queries.py`
- Modify: `src/orchestration/flows/athletes/etl.py`

- [ ] **Step 1: ADR — make sure silver SelectStep/DropStep eliminate `_ingest_timestamp`**

`encoder_sessions.silver.SelectStep` already updated in Task 2.1.

`jumping_sessions.silver.SelectStep`: change

```python
SelectStep([
    "session_id", "session_name", "test_date",
    "_athlete_name", "_ingest_timestamp",
    ...
]),
```

to

```python
SelectStep([
    "session_id", "session_name", "test_date", "_athlete_name",
    ...
]),
```

`progress.silver.DropStep`: change

```python
DropStep(["_athlete_id", "_source"]),
```

to

```python
DropStep(["_athlete_id", "_source", "_ingest_timestamp"]),
```

`velocity_profiles.silver.DropStep`: same change as progress.

`*.gold.DropStep`: change

```python
DropStep(["_ingest_timestamp", "_updated_at"]),
```

to

```python
DropStep(["_updated_at"]),
```

(applies to encoder_sessions, jumping_sessions, progress, velocity_profiles).

- [ ] **Step 2: Sprint trials silver — append a SelectStep**

In `src/orchestration/flows/sprint_trials/queries.py`, change the silver list to:

```python
"silver": [
    RenameStep({"Date": "date", "Split": "split_time", "Finish": "finish_time"}),
    CastStep([
        CastSpec("split_time",  "double"),
        CastSpec("finish_time", "double"),
    ]),
    SelectStep([
        "date", "split_time", "finish_time",
        "athlete_name", "test_name",
        "start_distance", "split_distance", "end_distance",
    ]),
],
```

(`_ingest_timestamp` from `CSVConnector` is dropped here. `_updated_at` is added by `etl.py` after step list runs.)

- [ ] **Step 3: Athletes silver — already drops `_ingest_timestamp`**

`AthletesFlow._explode_aliases` does explicit `df.select("id", ...)` projections so `_ingest_timestamp` from CSVConnector never propagates. No change needed here.

- [ ] **Step 4: Run all tests**

```bash
uv run pytest -x
```

Expected: all pass. Update assertions that referenced `_ingest_timestamp` in silver schema.

- [ ] **Step 5: Commit**

```bash
git add -A
git commit -m "refactor(silver): drop _ingest_timestamp; only _updated_at remains"
```

### Task 4.5: Gold whitelist via SelectStep

**Files:**
- Modify: `src/orchestration/flows/athletes/queries.py`
- Modify: `src/orchestration/flows/sprint_trials/queries.py`
- Modify: `src/orchestration/flows/adr/queries.py`

DDL declares gold columns; pipelines must produce exactly those. Add a final `SelectStep` to every gold step list to fail loud on extra columns and ensure ordering matches DDL.

- [ ] **Step 1: Athletes gold**

In `src/orchestration/flows/athletes/queries.py`, replace the file with:

```python
"""Athletes — step definitions per layer."""
from src.etl.steps import CastSpec, CastStep, SelectStep


ATHLETES_STEPS: dict = {
    "athletes": {
        "silver": [],
        "gold": [
            CastStep([
                CastSpec("id",   "integer"),
                CastSpec("year", "integer"),
            ]),
            SelectStep([
                "id", "name_viz", "full_name", "name", "lastname",
                "gender_short", "gender", "year", "profile",
            ]),
        ],
    },
}
```

(Drops `aliases`, `_source_file`, `_ingest_timestamp` — formerly stripped imperatively in `_gold`. Now the SelectStep handles it. The imperative loop in `etl.py:189-191` can be removed once this lands.)

- [ ] **Step 2: Sprint trials gold**

Append a final `SelectStep` to `SPRINT_TRIALS_STEPS["sprint_trials"]["gold"]`:

```python
SelectStep([
    "date", "split_time", "finish_time", "test_name",
    "start_distance", "split_distance", "end_distance",
    "second_split_time", "first_segment_distance", "second_segment_distance", "total_distance",
    "velocity_split", "velocity_finish", "velocity_average",
    "acceleration", "split_ratio", "velocity_gain", "velocity_gain_pct",
    "acceleration_from_rest_split", "acceleration_from_rest_full",
    "athlete_id",
]),
```

(`DropStep(["_updated_at"])` already in place — keep it before the SelectStep, or replace with the SelectStep alone since SelectStep is a strict whitelist.)

Recommended: replace `DropStep(["_updated_at"])` with the SelectStep above.

- [ ] **Step 3: ADR gold**

Append a final `SelectStep` to each of the four ADR gold step lists, matching the columns declared in `GOLD_TABLES` (Task 4.1).

For example, `encoder_sessions.gold`:

```python
"gold": [
    LookupStep(
        target="silver.athletes",
        left_on="_athlete_name",
        right_on="alias_normalized",
        attach=["athlete_id"],
        on_miss="warn",
    ),
    SelectStep([
        "session_id", "session_name", "test_date",
        "global_rep", "set_rep_label",
        "vm", "vmp", "vmax", "rom", "one_rm",
        "power", "load", "exercise", "fatigue", "pct_1rm", "exercise_id",
        "athlete_id",
    ]),
],
```

Apply the same pattern (LookupStep + SelectStep) to `jumping_sessions.gold`, `progress.gold`, `velocity_profiles.gold` using the columns declared in `GOLD_TABLES`.

- [ ] **Step 4: Update `AthletesFlow._gold` to drop the imperative column-strip loop**

In `src/orchestration/flows/athletes/etl.py`, in `_gold` method, remove:

```python
for column in ("aliases", "_source_file", "_ingest_timestamp"):
    if column in df.columns:
        df = df.drop(column)
```

(The new `SelectStep` does this declaratively.)

- [ ] **Step 5: Run end-to-end pipeline**

```bash
uv run python -m src.orchestration.ddl --reset
uv run python -m src.orchestration.ddl
uv run python -m src.orchestration.flows athletes
uv run python -m src.orchestration.flows sprint-trials --layer silver gold
```

Expected: no schema-mismatch errors. (ADR end-to-end requires real Firebase creds, defer to manual verification.)

- [ ] **Step 6: Commit**

```bash
git add -A
git commit -m "feat(gold): whitelist columns via SelectStep matching tables.py"
```

### Task 4.6: DDL test — declarations match runtime catalog

**Files:**
- Create: `tests/test_ddl_tables.py`

- [ ] **Step 1: Write the test**

```python
"""Tests for the tables.py DDL registry."""
import pytest

from src.orchestration.ddl.tables import SILVER_TABLES, GOLD_TABLES, all_tables
from src.utils.config import config


def test_silver_tables_namespaced():
    assert all(name.startswith("silver.") for name in SILVER_TABLES)


def test_gold_tables_namespaced():
    assert all(name.startswith("gold.") for name in GOLD_TABLES)


def test_silver_tables_all_have_updated_at():
    for full_name, ddl in SILVER_TABLES.items():
        assert "_updated_at" in ddl, f"{full_name} missing _updated_at"


def test_silver_tables_no_ingest_timestamp():
    for full_name, ddl in SILVER_TABLES.items():
        assert "_ingest_timestamp" not in ddl, f"{full_name} still has _ingest_timestamp"


def test_gold_tables_no_pipeline_meta():
    for full_name, ddl in GOLD_TABLES.items():
        assert "_updated_at" not in ddl, f"{full_name} has stale _updated_at"
        assert "_ingest_timestamp" not in ddl, f"{full_name} has _ingest_timestamp"


def test_all_tables_bootstrap(tmp_path):
    """After running silver+gold init modules, every table in tables.py exists in the catalog."""
    spark = config.get_spark()
    for db in ("silver", "gold"):
        spark.sql(f"DROP DATABASE IF EXISTS {db} CASCADE")

    import runpy
    runpy.run_module("src.orchestration.ddl.silver", run_name="__main__")
    runpy.run_module("src.orchestration.ddl.gold", run_name="__main__")

    catalog_tables = set()
    for db in ("silver", "gold"):
        for t in spark.catalog.listTables(db):
            catalog_tables.add(f"{db}.{t.name}")

    declared = set(all_tables().keys())
    missing = declared - catalog_tables
    assert not missing, f"Tables declared in tables.py but missing in catalog: {missing}"
```

- [ ] **Step 2: Run the test**

```bash
uv run pytest tests/test_ddl_tables.py -v
```

Expected: all 6 tests pass.

- [ ] **Step 3: Commit**

```bash
git add tests/test_ddl_tables.py
git commit -m "test(ddl): tables.py registry invariants + bootstrap parity"
```

---

## Phase 5 — Step refactors

### Task 5.1: Refactor `_explode_aliases` into composable Steps

**Files:**
- Modify: `src/orchestration/flows/athletes/etl.py`
- Modify: `src/orchestration/flows/athletes/queries.py`
- Modify: `tests/test_athletes_flow.py`

Today `_explode_aliases` is 60 lines of imperative DataFrame work in `etl.py`. Goal: express the logic as a step list in `queries.py`. The three union-paths (aliases, unpivot, name+lastname) need a new `UnionStep` that takes parallel sub-pipelines and union-by-name's their outputs.

- [ ] **Step 1: Add `UnionStep` to `src/etl/steps.py`**

```python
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
```

- [ ] **Step 2: Add a `FilterStep` for the per-branch non-null filtering**

```python
class FilterStep(Step):
    """Apply a Spark SQL WHERE expression."""

    def __init__(self, expr: str) -> None:
        self._expr = expr

    def run(self, df: DataFrame, entity: str) -> DataFrame:
        return df.filter(self._expr)
```

- [ ] **Step 3: Add a `NormalizeStep` for the alias_normalized column**

```python
class NormalizeStep(Step):
    """Apply native Spark normalization (lower + accent strip + whitespace
    collapse) to a column, writing the result to ``alias``.

    Equivalent to ``utils.text.normalize_name`` but without UDFs.
    """

    def __init__(self, source: str, alias: str) -> None:
        self._source = source
        self._alias = alias

    def run(self, df: DataFrame, entity: str) -> DataFrame:
        normalized = sf.lower(
            sf.regexp_replace(
                sf.translate(
                    sf.col(self._source),
                    "ÁÀÄÂÃÅáàäâãåÉÈËÊéèëêÍÌÏÎíìïîÓÒÖÔÕóòöôõÚÙÜÛúùüûÑñÇç",
                    "AAAAAAaaaaaaEEEEeeeeIIIIiiiiOOOOOoooooUUUUuuuuNnCc",
                ),
                r"\s+", " ",
            )
        )
        return df.withColumn(self._alias, sf.trim(normalized))
```

- [ ] **Step 4: Express alias explosion in `queries.py`**

Replace `ATHLETES_STEPS["athletes"]["silver"] = []` with:

```python
"silver": [
    SelectStep(["id", "aliases", "name_viz", "full_name", "name", "lastname"]),
    UnionStep([
        # Path 1: pipe-separated aliases column → row per alias
        [
            SelectStep(["id", "aliases"]),
            SplitArrayStep([SplitArraySpec(
                source="aliases", separator="\\|",
                element_dtype="string", alias="aliases_arr",
            )]),
            ExplodeArrayStep(source="aliases_arr", alias="alias"),
            FilterStep("alias IS NOT NULL AND trim(alias) <> ''"),
            DeriveStep([DerivedSpec("alias_source", "'aliases'")]),
            SelectStep(["id", "alias", "alias_source"]),
        ],
        # Path 2: unpivot the four name-bearing columns
        [
            SelectStep(["id", "name_viz", "full_name", "name", "lastname"]),
            UnpivotStep(
                id_columns=["id"],
                value_columns=["name_viz", "full_name", "name", "lastname"],
                var_name="alias_source",
                value_name="alias",
            ),
            FilterStep("alias IS NOT NULL AND trim(alias) <> ''"),
            SelectStep(["id", "alias", "alias_source"]),
        ],
        # Path 3: synthetic 'name + lastname' concat
        [
            SelectStep(["id", "name", "lastname"]),
            DeriveStep([DerivedSpec("alias", "concat_ws(' ', name, lastname)")]),
            FilterStep("alias IS NOT NULL AND trim(alias) <> ''"),
            DeriveStep([DerivedSpec("alias_source", "'name_lastname'")]),
            SelectStep(["id", "alias", "alias_source"]),
        ],
    ]),
    NormalizeStep(source="alias", alias="alias_normalized"),
    RenameStep({"id": "athlete_id"}),
],
```

(Final dropDuplicates + `_updated_at` happen in `etl.py` after the step list runs.)

- [ ] **Step 5: Simplify `AthletesFlow._silver`**

In `src/orchestration/flows/athletes/etl.py`, replace the current `_silver` body with:

```python
def _silver(
    self,
    date: Optional[str] = None,
    bronze_base: Optional[str] = None,
) -> Any:
    from .queries import ATHLETES_STEPS

    silver_steps = ATHLETES_STEPS["athletes"]["silver"]
    entity_dir = os.path.join(bronze_base or config.paths["bronze"], "athletes")

    if date:
        df = CSVConnector().run(entity_dir, date=date, mode="exact", sep=";")
    else:
        df = CSVConnector().run(entity_dir, mode="latest", sep=";")

    if df.isEmpty():
        logger.warning("[athletes] Bronze is empty - skipping Silver.")
        return df

    for step in silver_steps:
        df = step.run(df, "athletes")
    df = df.dropDuplicates(["athlete_id", "alias_normalized"])
    df = df.withColumn("_updated_at", sf.lit(datetime.now().isoformat()))

    DeltaSink().run(df, table="silver.athletes", mode="overwrite")
    logger.info(f"[athletes] Silver: {df.count()} alias rows")
    return df
```

Delete the `_explode_aliases` static method.

- [ ] **Step 6: Update tests**

In `tests/test_athletes_flow.py`, the assertions on silver column set should still pass (`athlete_id`, `alias`, `alias_normalized`, `alias_source`, `_updated_at`). Any tests that introspected `_explode_aliases` directly need to be rewritten against the public `_silver` flow.

- [ ] **Step 7: Run tests**

```bash
uv run pytest tests/test_athletes_flow.py tests/test_steps.py -v
```

Expected: all pass.

- [ ] **Step 8: Commit**

```bash
git add -A
git commit -m "refactor(athletes): silver via composable Steps (UnionStep/FilterStep/NormalizeStep)"
```

### Task 5.2: Replace `LookupStep` UDF with native Spark normalization

**Files:**
- Modify: `src/etl/steps.py`
- Test: `tests/test_lookup_step.py`

Reuse the same SQL expression from `NormalizeStep` (Task 5.1) inside `LookupStep` so the join key is computed without a Python UDF.

- [ ] **Step 1: Extract a private helper**

In `src/etl/steps.py`, near the top of the file:

```python
_ACCENT_FROM = "ÁÀÄÂÃÅáàäâãåÉÈËÊéèëêÍÌÏÎíìïîÓÒÖÔÕóòöôõÚÙÜÛúùüûÑñÇç"
_ACCENT_TO   = "AAAAAAaaaaaaEEEEeeeeIIIIiiiiOOOOOoooooUUUUuuuuNnCc"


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
```

`NormalizeStep` (added in Task 5.1) should be rewritten to call `_normalize_column`:

```python
class NormalizeStep(Step):
    def __init__(self, source: str, alias: str) -> None:
        self._source = source
        self._alias = alias

    def run(self, df: DataFrame, entity: str) -> DataFrame:
        return df.withColumn(self._alias, _normalize_column(sf.col(self._source)))
```

- [ ] **Step 2: Use `_normalize_column` inside `LookupStep`**

Replace the UDF block in `LookupStep.run`:

```python
join_key = self._left_on
if self._normalize:
    join_key = "_lookup_left_normalized"
    normalize_udf = sf.udf(_normalize_name, StringType())
    df = df.withColumn(join_key, normalize_udf(sf.col(self._left_on)))
```

with:

```python
join_key = self._left_on
if self._normalize:
    join_key = "_lookup_left_normalized"
    df = df.withColumn(join_key, _normalize_column(sf.col(self._left_on)))
```

Remove the `from ..utils.text import normalize_name as _normalize_name` import inside `run` — no longer needed.

- [ ] **Step 3: Verify parity tests**

In `tests/test_lookup_step.py`, add:

```python
def test_lookup_normalization_matches_python_normalize_name(spark):
    """Native-Spark normalization in LookupStep matches utils.text.normalize_name."""
    from src.utils.text import normalize_name
    from src.etl.steps import _normalize_column
    inputs = ["Álex Smith", "  María   GARCÍA  ", "Roi Núñez", "ALEX"]
    py_outputs = [normalize_name(s) for s in inputs]

    df = spark.createDataFrame([(s,) for s in inputs], ["alias"])
    sf_outputs = [
        row["normalized"]
        for row in df.withColumn("normalized", _normalize_column(sf.col("alias"))).collect()
    ]
    assert sf_outputs == py_outputs
```

- [ ] **Step 4: Run tests**

```bash
uv run pytest tests/test_lookup_step.py tests/test_text.py -v
```

Expected: all pass.

- [ ] **Step 5: Commit**

```bash
git add src/etl/steps.py tests/test_lookup_step.py
git commit -m "perf(lookup): native Spark normalization (no UDF)"
```

---

## Phase 6 — Verification + docs

### Task 6.1: Update CLAUDE.md

**Files:**
- Modify: `CLAUDE.md`

- [ ] **Step 1: Update the Connector abstraction line**

Replace:

```
**Connector abstraction** (`src/connectors/`): abstract `SourceConnector` / `SinkConnector` ABCs with concrete implementations for CSV, Excel, JSON, Delta, REST APIs (generic + Firebase). `get_connector()` / `get_sink()` factories select by name (note: unknown names silently fall back to CSV).
```

with:

```
**Connector abstraction** (`src/connectors/`): abstract `SourceConnector` / `SinkConnector` ABCs with concrete implementations for CSV, Excel, JSON, Delta, and Firebase (Firestore). `RestApiConnector` is the abstract base for REST sources. Concrete connectors are imported directly — no string-keyed factory.
```

- [ ] **Step 2: Add a "Schema-as-data" section under "Key design decisions"**

Insert (between "Configuration" and "PySpark version constraint"):

```
- **Warehouse contract** (`src/orchestration/ddl/tables.py`): SQL DDL strings for every silver and gold table. The DDL package is the unique creator of catalog tables — `DeltaSink.run(table=...)` writes via `saveAsTable` and fails loud on schema drift. Run `uv run python -m src.orchestration.ddl` once after a fresh clone or `--reset`. Schema changes are paired with an `ALTER TABLE` in `evolution.py::CHANGES`. Bronze remains unstructured (files only).
```

- [ ] **Step 3: Update silver-meta rule in the Athletes / sprint / ADR descriptions**

If any line says silver carries `_ingest_timestamp`, change it to "carries only `_updated_at`".

- [ ] **Step 4: Commit**

```bash
git add CLAUDE.md
git commit -m "docs: CLAUDE.md reflects schema-as-data + silver-meta rules"
```

### Task 6.2: Update memory

**Files:**
- Modify: `~/.claude/projects/C--vila-atletismo-athletics-pipeline/memory/feedback_keep_ingest_timestamp.md`

- [ ] **Step 1: Rewrite memory body**

```markdown
---
name: silver-meta-only-updated-at
description: Silver layer carries only `_updated_at`. No `_ingest_timestamp`. Gold strips all pipeline-meta.
type: feedback
---

Silver tables carry only `_updated_at` as pipeline-meta. `_ingest_timestamp` lives in bronze (it is the bronze ingest moment); pulling it through to silver was redundant. Gold has no pipeline-meta — Delta history is the lineage record.

**Why:** User explicitly tightened the rule on 2026-04-28 during the cleanup-anomalies refactor. Schema-as-data file (`src/orchestration/ddl/tables.py`) is the single source of truth and intentionally omits `_ingest_timestamp` from every silver DDL.

**How to apply:** When writing or modifying a silver step list, ensure the final projection drops `_ingest_timestamp`. When declaring a new silver table in `tables.py`, include `_updated_at STRING NOT NULL` and nothing else from the pipeline-meta family. Gold tables must declare neither.
```

- [ ] **Step 2: Update MEMORY.md index entry**

If the entry title changed, update the line in `MEMORY.md`:

```
- [Silver meta = only _updated_at](feedback_keep_ingest_timestamp.md) — bronze keeps ingest timestamp; silver only `_updated_at`; gold strips all
```

### Task 6.3: Full verification pass

- [ ] **Step 1: Reset + bootstrap warehouse from clean**

```bash
uv run python -m src.orchestration.ddl --reset
uv run python -m src.orchestration.ddl
```

Expected: 6 silver tables + 6 gold tables created.

- [ ] **Step 2: Run all three flows end-to-end**

```bash
uv run python -m src.orchestration.flows athletes
uv run python -m src.orchestration.flows sprint-trials
# ADR requires Firebase creds — skip or run manually
```

Expected: no errors. Silver and gold tables populated.

- [ ] **Step 3: Run full test suite**

```bash
uv run pytest -v
```

Expected: all tests pass.

- [ ] **Step 4: Lint + type check**

```bash
uv run black src/ tests/
uv run isort src/ tests/
uv run flake8 src/ tests/
uv run mypy src/
```

Expected: no errors.

- [ ] **Step 5: Final commit if formatters touched anything**

```bash
git add -A
git diff --cached --stat
git commit -m "chore: format" || true
```

### Task 6.4: Open PR

- [ ] **Step 1: Push branch**

```bash
git push -u origin feat/cleanup-anomalies
```

- [ ] **Step 2: Open PR via gh**

```bash
gh pr create --title "Cleanup anomalies + schema-as-data DDL" --body "$(cat <<'EOF'
## Summary
- Removes 28 anomalies/discrepancies/dead code paths catalogued during the codebase audit.
- Introduces `src/orchestration/ddl/tables.py` as the single SQL-DDL source of truth for silver+gold.
- Tightens DeltaSink to fail loud on schema drift (no `overwriteSchema`, no implicit table creation).
- Strips `_ingest_timestamp` from silver — only `_updated_at` remains.
- Refactors athletes-silver alias explosion into composable Steps; replaces LookupStep UDF with native Spark normalization.

## Test plan
- [ ] `uv run python -m src.orchestration.ddl --reset && uv run python -m src.orchestration.ddl`
- [ ] `uv run python -m src.orchestration.flows athletes`
- [ ] `uv run python -m src.orchestration.flows sprint-trials`
- [ ] `uv run pytest`
- [ ] Manual: ADR end-to-end with Firebase creds

🤖 Generated with [Claude Code](https://claude.com/claude-code)
EOF
)"
```

- [ ] **Step 3: Return URL**

The `gh pr create` command prints the PR URL. Share it with the user.

---

## Self-review checklist

- [x] Spec coverage: every issue from the 28-item report has a task. Cross-checked against the conversation.
- [x] Placeholder scan: no TBD / TODO / "implement later" / "similar to" / vague-handling phrases.
- [x] Type consistency: `SILVER_TABLES` / `GOLD_TABLES` / `all_tables()` used consistently. `_normalize_column` referenced by both `NormalizeStep` and `LookupStep`. `byte_size` rename applied in both `raw_ingestor.py` and `evolution.py::CHANGES`.

## Issue → Task mapping

| Issue # | Description | Task |
|---|---|---|
| 1 | DDL split 3 ways | 1.1, 4.1, 4.2 |
| 2 | api.py vs rest_api.py | 1.3 |
| 3 | factories never called | 1.3 |
| 4 | load_from_yaml unused | 1.2 |
| 5 | export.formats unused | 1.2 |
| 6 | evolution.py empty CHANGES | retained as template (no task) |
| 7 | Module-level singletons doubled | 1.4 |
| 8 | try/except ImportError shim | 1.5 |
| 9 | Silver write-mode outlier (sprint_trials append) | 3.5 |
| 10 | AthletesFlow._silver ignores queries | 5.1 |
| 11 | CSVConnector metadata divergence | 2.4 |
| 12 | Sprint trials sep default | 3.5 |
| 13 | athletes/etl.py missing __main__ | 3.1 |
| 14 | _athlete_id naming overload | doc-only — left as-is |
| 15 | Cascade only on AthletesFlow | by design — left as-is |
| 16 | Empty __init__.py | 3.2 |
| 17 | Firebase API key hardcoded | left per user instruction |
| 18 | _count_rows wrong | 2.2 |
| 19 | _count_rows OOM | 2.2 |
| 20 | CSVConnector empty list crash | 2.3 |
| 21 | LookupStep UDF | 5.2 |
| 22 | Sinks toPandas | left per user (Decision 9 = B) |
| 23 | DeltaSink df.count() | 4.3 |
| 24 | SourceConnector init log | 3.3 |
| 25 | ExplodeStep hardcoded type | left as-is — Firebase-coupled by design |
| 26 | DISTANCE_MAP single entry | left as-is — extensible structure |
| 27 | _LOOKUP_ATHLETE shared singleton | 3.4 |
| 28 | SPARK_HOME pop side effect | left as-is — necessary, documented |
| BUG | encoder_sessions phantom rep/set_number | 2.1 |

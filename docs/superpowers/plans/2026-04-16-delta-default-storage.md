# Delta Lake as Default Storage — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Replace inline CSV side-effects in Silver/Gold ETL with Delta Lake named tables, and make flat-file export an opt-in Prefect flow parameter.

**Architecture:** ETL classes (`validate.py`, `transform.py`) become pure transformers that only return DataFrames. The flow (`_run_pipeline`) owns all writes — calling `DeltaSink` after each layer. Export to CSV/Excel/JSON only runs when `export=True` is passed, which Prefect renders as a UI toggle.

**Tech Stack:** PySpark 3.5.x, Delta Lake (`delta-spark`), Apache Derby metastore (already configured), Prefect 3.x (optional wrapper).

**Branch:** `feat/delta-default-storage`

---

## File Map

| File | Change |
|---|---|
| `src/etl/validate.py` | Remove CSV write from `validate_data` |
| `src/etl/transform.py` | Remove CSV write from `transform_data` |
| `src/etl/export.py` | Remove `export_to_delta()` method and its `'delta'` branch |
| `src/orchestration/flows.py` | Add `DeltaSink` writes + `export: bool = False` parameter |
| `src/orchestration/adr_etl.py` | Add `export: bool = False` parameter to `_adr_pipeline` |
| `tests/test_etl.py` | Add tests for pure transformers and Delta writes |

---

## Task 1: Make `validate_data` a pure transformer

**Files:**
- Modify: `src/etl/validate.py:76-80`
- Test: `tests/test_etl.py`

- [ ] **Step 1: Write the failing test**

Add to `tests/test_etl.py`, inside `TestDataValidator`:

```python
def test_validate_data_does_not_write_csv(self):
    """validate_data must not write any CSV files as a side-effect."""
    import glob
    from src.etl.validate import validate_data

    spark = config.get_spark()
    data = [('A001', 'test', 'user', 'f')]
    df = spark.createDataFrame(data, ['id', 'name', 'lastname', 'gender_short'])

    files_before = set(glob.glob("data/silver/*.csv"))
    validate_data(df, 'athletes')
    files_after = set(glob.glob("data/silver/*.csv"))

    assert files_before == files_after
```

- [ ] **Step 2: Run it to confirm it fails**

```bash
uv run pytest tests/test_etl.py::TestDataValidator::test_validate_data_does_not_write_csv -v
```

Expected: FAIL — a new timestamped `.csv` is found in `data/silver/`.

- [ ] **Step 3: Remove the CSV write from `validate_data`**

In `src/etl/validate.py`, replace the entire `validate_data` function with:

```python
def validate_data(df: DataFrame, entity_type: str) -> Tuple[DataFrame, Dict]:
    """
    Main validation function — promotes data from Bronze to Silver layer.

    Returns a clean DataFrame and a validation report. Does NOT write to disk —
    the caller (flow) is responsible for persisting the result.

    Supported entity types: athletes, events, performances.
    ADR Firebase entities are handled by the query engine in adr_etl.py.
    """
    validator = DataValidator()

    if entity_type == 'athletes':
        df_clean, report = validator.validate_athletes(df)
    elif entity_type in ('performances', 'events'):
        df_clean = df.withColumn('_layer', sf.lit('silver')) \
                     .withColumn('_validated_at', sf.lit(datetime.now().isoformat()))
        report = {'total_records': df.count(), 'valid_records': df_clean.count(), 'issues': []}
    else:
        raise ValueError(f"Unknown entity type: {entity_type}")

    return df_clean, report
```

Also remove the unused `ensure_dir` import if it is no longer referenced anywhere else in the file. Check with:

```bash
grep -n "ensure_dir" src/etl/validate.py
```

If the only reference was in the removed block, remove it from the import line:

```python
from ..utils.io import load_config
```

- [ ] **Step 4: Run all ETL tests**

```bash
uv run pytest tests/test_etl.py -v
```

Expected: all tests pass including the new one.

- [ ] **Step 5: Commit**

```bash
git add src/etl/validate.py tests/test_etl.py
git commit -m "refactor(validate): remove CSV side-effect, validate_data is now a pure transformer"
```

---

## Task 2: Make `transform_data` a pure transformer

**Files:**
- Modify: `src/etl/transform.py:63-67`
- Test: `tests/test_etl.py`

- [ ] **Step 1: Write the failing test**

Add to `tests/test_etl.py`, inside `TestDataTransformer`:

```python
def test_transform_data_does_not_write_csv(self):
    """transform_data must not write any CSV files as a side-effect."""
    import glob
    from src.etl.transform import transform_data

    import pyspark.sql.functions as sf
    spark = config.get_spark()
    data = [('A001', 'test', 'user', 'f', 'Runner')]
    df = spark.createDataFrame(data, ['id', 'name', 'lastname', 'gender_short', 'profile'])
    df = df.withColumn('_layer', sf.lit('silver'))

    files_before = set(glob.glob("data/gold/*.csv"))
    transform_data(df, 'athletes')
    files_after = set(glob.glob("data/gold/*.csv"))

    assert files_before == files_after
```

- [ ] **Step 2: Run it to confirm it fails**

```bash
uv run pytest tests/test_etl.py::TestDataTransformer::test_transform_data_does_not_write_csv -v
```

Expected: FAIL — a new timestamped `.csv` is found in `data/gold/`.

- [ ] **Step 3: Remove the CSV write from `transform_data`**

In `src/etl/transform.py`, replace the entire `transform_data` function with:

```python
def transform_data(df: DataFrame, entity_type: str) -> DataFrame:
    """
    Main transformation function — promotes data from Silver to Gold layer.

    Returns a transformed DataFrame. Does NOT write to disk —
    the caller (flow) is responsible for persisting the result.

    Supported entity types: athletes, events, performances.
    ADR Firebase entities are handled by the query engine in adr_etl.py.
    """
    transformer = DataTransformer()

    if entity_type == 'athletes':
        return transformer.transform_athletes(df)
    elif entity_type in ('performances', 'events'):
        return df.withColumn('_layer', sf.lit('gold')) \
                 .withColumn('_transformed_at', sf.lit(datetime.now().isoformat()))
    else:
        raise ValueError(f"Unknown entity type: {entity_type}")
```

Also remove the unused `ensure_dir` import if it is no longer referenced elsewhere in the file:

```bash
grep -n "ensure_dir" src/etl/transform.py
```

If only referenced in the removed block, update the import to:

```python
from ..utils.io import load_config
```

- [ ] **Step 4: Run all ETL tests**

```bash
uv run pytest tests/test_etl.py -v
```

Expected: all tests pass.

- [ ] **Step 5: Commit**

```bash
git add src/etl/transform.py tests/test_etl.py
git commit -m "refactor(transform): remove CSV side-effect, transform_data is now a pure transformer"
```

---

## Task 3: Remove `export_to_delta` from `DataExporter`

**Files:**
- Modify: `src/etl/export.py:32-40, 72-74`
- Test: `tests/test_etl.py`

- [ ] **Step 1: Write the failing test**

Add a new test class to `tests/test_etl.py`:

```python
class TestDataExporter:
    """Tests for DataExporter class."""

    def test_export_to_delta_does_not_exist(self):
        """Delta is no longer an export format — it is the pipeline's native storage."""
        from src.etl.export import DataExporter
        exporter = DataExporter()
        assert not hasattr(exporter, 'export_to_delta')
```

- [ ] **Step 2: Run it to confirm it fails**

```bash
uv run pytest tests/test_etl.py::TestDataExporter::test_export_to_delta_does_not_exist -v
```

Expected: FAIL — `export_to_delta` still exists.

- [ ] **Step 3: Remove `export_to_delta` and its branch from `export.py`**

In `src/etl/export.py`, remove the `export_to_delta` method (lines 32–40):

```python
# DELETE this entire method:
def export_to_delta(
    self,
    df: DataFrame,
    filename: str,
    mode: str = "overwrite",
    partition_by: list | str | None = None,
) -> str:
    """Export Spark DataFrame as a Delta Lake table in the Gold layer."""
    return DeltaSink().run(df, os.path.join(self.gold_path, filename), mode=mode, partition_by=partition_by)
```

In `export_data`, remove the `'delta'` branch:

```python
# DELETE these two lines:
elif fmt == 'delta':
    exported['delta'] = exporter.export_to_delta(df, filename)
```

Also remove the `DeltaSink` import at the top of `export.py` if it is no longer used:

```bash
grep -n "DeltaSink" src/etl/export.py
```

If the only reference was in the removed method, update the import line:

```python
from ..connectors.sinks import CSVSink, ExcelSink, JSONSink
```

- [ ] **Step 4: Run all ETL tests**

```bash
uv run pytest tests/test_etl.py -v
```

Expected: all tests pass.

- [ ] **Step 5: Commit**

```bash
git add src/etl/export.py tests/test_etl.py
git commit -m "refactor(export): remove export_to_delta, Delta is pipeline storage not an export format"
```

---

## Task 4: Wire Delta writes and export parameter into `_run_pipeline`

**Files:**
- Modify: `src/orchestration/flows.py:39-64`
- Test: `tests/test_etl.py`

- [ ] **Step 1: Write the failing tests**

Add a new test class to `tests/test_etl.py`:

```python
class TestRunPipeline:
    """Tests for the _run_pipeline orchestration function."""

    def test_run_pipeline_writes_silver_delta_table(self):
        """After running the pipeline, silver.<entity> Delta table must exist."""
        from pathlib import Path
        from src.orchestration.flows import _run_pipeline

        source = str(Path(__file__).parent.parent / "data" / "sample" / "athletes_sample.csv")
        _run_pipeline("athletes", source=source, export=False)

        spark = config.get_spark()
        assert spark.catalog.tableExists("silver.athletes")

    def test_run_pipeline_writes_gold_delta_table(self):
        """After running the pipeline, gold.<entity> Delta table must exist."""
        from pathlib import Path
        from src.orchestration.flows import _run_pipeline

        source = str(Path(__file__).parent.parent / "data" / "sample" / "athletes_sample.csv")
        _run_pipeline("athletes", source=source, export=False)

        spark = config.get_spark()
        assert spark.catalog.tableExists("gold.athletes")

    def test_run_pipeline_does_not_export_by_default(self, monkeypatch):
        """export=False (default) must not call export_data."""
        from pathlib import Path
        import src.orchestration.flows as flows_module
        from src.orchestration.flows import _run_pipeline

        export_calls = []
        monkeypatch.setattr(flows_module, "export_data", lambda *a, **kw: export_calls.append(a) or {})

        source = str(Path(__file__).parent.parent / "data" / "sample" / "athletes_sample.csv")
        _run_pipeline("athletes", source=source, export=False)

        assert export_calls == []

    def test_run_pipeline_exports_when_requested(self, monkeypatch):
        """export=True must call export_data exactly once."""
        from pathlib import Path
        import src.orchestration.flows as flows_module
        from src.orchestration.flows import _run_pipeline

        export_calls = []
        monkeypatch.setattr(flows_module, "export_data", lambda *a, **kw: export_calls.append(a) or {})

        source = str(Path(__file__).parent.parent / "data" / "sample" / "athletes_sample.csv")
        _run_pipeline("athletes", source=source, export=True)

        assert len(export_calls) == 1
```

- [ ] **Step 2: Run them to confirm they fail**

```bash
uv run pytest tests/test_etl.py::TestRunPipeline -v
```

Expected: all four FAIL — Delta tables not written, export always called.

- [ ] **Step 3: Update `_run_pipeline` in `flows.py`**

Add `DeltaSink` to the imports at the top of `flows.py`. In the `try` block:

```python
from ..connectors.sinks.delta import DeltaSink
```

In the `except` block:

```python
from src.connectors.sinks.delta import DeltaSink  # type: ignore
```

Replace the entire `_run_pipeline` function with:

```python
def _run_pipeline(entity: str, source: Optional[str] = None, export_name: Optional[str] = None, export: bool = False) -> Dict[str, Any]:
    """Run the ETL pipeline sequentially (ingest -> validate -> transform -> export).

    Writes Silver and Gold layers as Delta named tables.
    Flat-file export (CSV/Excel/JSON) only runs when export=True.
    """
    print(f"Running pipeline for entity={entity} source={source}")

    if source is None:
        source = f"data/sample/{entity}_sample.csv"

    df_bronze = ingest_data(source, entity)

    df_silver, validation_report = validate_data(df_bronze, entity)
    DeltaSink().run(df_silver, table=f"silver.{entity}")

    df_gold = transform_data(df_silver, entity)
    DeltaSink().run(df_gold, table=f"gold.{entity}")

    exported = {}
    if export:
        if export_name is None:
            export_name = f"{entity}_final"
        exported = export_data(df_gold, export_name)

    return {
        "entity": entity,
        "source": source,
        "validation": validation_report,
        "exported": exported,
    }
```

- [ ] **Step 4: Run all tests**

```bash
uv run pytest tests/test_etl.py -v
```

Expected: all tests pass.

- [ ] **Step 5: Commit**

```bash
git add src/orchestration/flows.py tests/test_etl.py
git commit -m "feat(flows): write Silver/Gold as Delta tables, add export=False parameter"
```

---

## Task 5: Add `export` parameter to the ADR pipeline

**Files:**
- Modify: `src/orchestration/adr_etl.py:193-245`

- [ ] **Step 1: Add `export: bool = False` to `_adr_pipeline`**

In `src/orchestration/adr_etl.py`, replace the signature and docstring of `_adr_pipeline` and add the export block inside the collection loop.

Replace the function signature:

```python
def _adr_pipeline(
    collections: Optional[List[str]] = None,
    user: Optional[str] = None,
    password: Optional[str] = None,
    layers: Optional[List[str]] = None,
    date: Optional[str] = None,
    export: bool = False,
) -> Dict[str, Dict[str, Any]]:
    """
    Run the ADR pipeline for the requested layers and collections.

    Args:
        collections: Firestore collections to process. Defaults to all in ADR_QUERIES.
        user:        Firebase email. Falls back to ``adr_user`` env var.
        password:    Firebase password. Falls back to ``adr_password`` env var.
        layers:      Layers to run — any subset of ('bronze', 'silver', 'gold').
                     Defaults to all three.
        date:        Bronze partition date (YYYYMMDD) to read when starting from
                     silver or gold without running bronze first.
        export:      When True, write Gold DataFrames to JSON in data/gold/adr/<collection>/.
                     Defaults to False.
    """
```

Inside the loop, after the `if "gold" in _layers:` block and before `results[collection] = ...`, add:

```python
        if export and gold_df is not None and not gold_df.isEmpty():
            gold_path = load_config("configs/config.yaml")["paths"]["gold"]
            dest = os.path.join(gold_path, "adr", collection, f"{collection}_final")
            JSONSink().run(gold_df, dest)
            logger.info(f"[{collection}] exported Gold to JSON: {dest}")
```

- [ ] **Step 2: Pass `export` through to the Prefect flow wrapper**

`adr_etl_flow` is built by `_wrap_as_flow(_adr_pipeline, ...)` which passes kwargs through. No code change needed — Prefect will pick up the new parameter automatically from the function signature.

- [ ] **Step 3: Add `export` to the CLI parser**

In the `if __name__ == "__main__":` block, add to `parser`:

```python
parser.add_argument(
    "--export", action="store_true", default=False,
    help="Export Gold layer to JSON files after writing Delta tables.",
)
```

And pass it to the flow call:

```python
adr_etl_flow(
    collections=args.collections,
    layers=args.layers,
    date=args.date,
    user=args.user,
    password=args.password,
    export=args.export,
)
```

- [ ] **Step 4: Run all tests**

```bash
uv run pytest tests/ -v
```

Expected: all tests pass.

- [ ] **Step 5: Commit**

```bash
git add src/orchestration/adr_etl.py
git commit -m "feat(adr_etl): add export=False parameter, exports Gold to JSON when True"
```

---

## Task 6: Final verification

- [ ] **Step 1: Run the full test suite with coverage**

```bash
uv run pytest tests/ --cov=src --cov-report=term-missing -v
```

Expected: all tests pass, no regressions.

- [ ] **Step 2: Smoke-test the athletics pipeline end-to-end**

```bash
uv run python -m src.orchestration.flows run --entity athletes
```

Expected output includes:
```
DeltaSink wrote N records to table silver.athletes
DeltaSink wrote N records to table gold.athletes
```
No CSV files written to `data/silver/` or `data/gold/` beyond what was already there.

- [ ] **Step 3: Verify the Delta tables are queryable**

```bash
uv run python -c "
from src.utils.config import config
spark = config.get_spark()
spark.table('silver.athletes').show(3)
spark.table('gold.athletes').show(3)
"
```

Expected: data prints without error.

- [ ] **Step 4: Commit any final cleanup, then open PR**

```bash
git push -u origin feat/delta-default-storage
gh pr create --title "feat: Delta Lake as default Silver/Gold storage" --body "$(cat <<'EOF'
## Summary
- `validate_data` and `transform_data` are now pure transformers (no CSV side-effects)
- `_run_pipeline` writes Silver and Gold as named Delta tables after each layer
- Flat-file export (CSV/Excel/JSON) only runs when `export=True` is passed
- `export=True` exposed as Prefect UI toggle on both athletics and ADR flows
- `DataExporter.export_to_delta()` removed — Delta is pipeline storage, not an export format

## Test plan
- [ ] All existing ETL tests pass
- [ ] New tests verify no CSV side-effects from validate_data / transform_data
- [ ] New tests verify Delta tables written by _run_pipeline
- [ ] New tests verify export skipped by default, called when export=True
- [ ] Smoke test: athletics pipeline end-to-end writes silver.athletes and gold.athletes

🤖 Generated with [Claude Code](https://claude.com/claude-code)
EOF
)"
```

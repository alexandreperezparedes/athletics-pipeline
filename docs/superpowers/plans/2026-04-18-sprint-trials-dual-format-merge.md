# Sprint Trials Dual-Format Merge Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Merge old-format (Date/Split/Finish/Comment) and new-format (Athlete/Test/Date/Split/Finish/Comment) Sprint Trials CSVs into a single unified silver schema.

**Architecture:** `_read_bronze` reads each CSV individually and unions with `allowMissingColumns=True` so mixed-format partitions produce a single DataFrame where old-format rows have `Athlete=null`. `_sprint_trials_silver` detects format by column presence, applies format-specific normalization helpers, unions the results, and runs the existing `CastStep`. `TABLA_DISTANCE_MAP` in `queries.py` drives distance assignment for new-format tests.

**Tech Stack:** PySpark 3.5.x, `pyspark.sql.functions`, loguru, pytest

---

## File Map

| File | Change |
|---|---|
| `src/orchestration/flows/sprint_trials/queries.py` | Add `TABLA_DISTANCE_MAP`; remove `DeriveStep` from silver steps |
| `src/orchestration/flows/sprint_trials/etl.py` | Update `_read_bronze` (per-file union); add `_normalize_old_format`, `_normalize_new_format`; update `_sprint_trials_silver` |
| `tests/test_sprint_trials_etl.py` | Update broken tests; add tests for both normalizers and mixed-format union |

---

### Task 1: Add `TABLA_DISTANCE_MAP` and simplify silver steps in `queries.py`

**Files:**
- Modify: `src/orchestration/flows/sprint_trials/queries.py`

- [ ] **Step 1: Write the failing test**

```python
# In tests/test_sprint_trials_etl.py — add inside TestSprintTrialsSilverSteps:

def test_tabla_distance_map_has_tabla_key(self):
    from src.orchestration.flows.sprint_trials.queries import TABLA_DISTANCE_MAP
    assert "tabla" in TABLA_DISTANCE_MAP
    assert TABLA_DISTANCE_MAP["tabla"] == (-20, -10, 0)

def test_silver_steps_has_only_cast_step(self):
    from src.orchestration.flows.sprint_trials.queries import SPRINT_TRIALS_STEPS
    from src.etl.steps import CastStep
    silver_steps = SPRINT_TRIALS_STEPS["sprint_trials"]["silver"]
    assert len(silver_steps) == 1
    assert isinstance(silver_steps[0], CastStep)
```

- [ ] **Step 2: Run tests to verify they fail**

```
uv run pytest tests/test_sprint_trials_etl.py::TestSprintTrialsSilverSteps::test_tabla_distance_map_has_tabla_key tests/test_sprint_trials_etl.py::TestSprintTrialsSilverSteps::test_silver_steps_has_only_cast_step -v
```

Expected: FAIL — `TABLA_DISTANCE_MAP` not found, and silver_steps has 2 items.

- [ ] **Step 3: Update `queries.py`**

Replace the entire file with:

```python
"""Sprint Trials — step definitions per layer."""
try:
    from ....etl.steps import CastSpec, CastStep
except Exception:
    from src.etl.steps import CastSpec, CastStep  # type: ignore

TABLA_DISTANCE_MAP: dict[str, tuple[int, int, int]] = {
    "tabla": (-20, -10, 0),
}

SPRINT_TRIALS_STEPS: dict = {
    "sprint_trials": {
        "silver": [
            CastStep([
                CastSpec("Split",  "double", "split_time"),
                CastSpec("Finish", "double", "finish_time"),
            ]),
        ],
        "gold": [],
    }
}
```

- [ ] **Step 4: Run tests to verify they pass**

```
uv run pytest tests/test_sprint_trials_etl.py::TestSprintTrialsSilverSteps::test_tabla_distance_map_has_tabla_key tests/test_sprint_trials_etl.py::TestSprintTrialsSilverSteps::test_silver_steps_has_only_cast_step -v
```

Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add src/orchestration/flows/sprint_trials/queries.py
git commit -m "feat(sprint-trials): add TABLA_DISTANCE_MAP, remove DeriveStep from silver steps"
```

---

### Task 2: Add `_normalize_old_format` to `etl.py`

**Files:**
- Modify: `src/orchestration/flows/sprint_trials/etl.py`
- Test: `tests/test_sprint_trials_etl.py`

Old-format rows: parse `Comment` → `athlete_name`, distances, `test_name`. Produces columns: `Date, Split, Finish, athlete_name, test_name, start_distance, split_distance, end_distance`.

- [ ] **Step 1: Write the failing tests**

Add a new class `TestNormalizeOldFormat` in `tests/test_sprint_trials_etl.py`:

```python
class TestNormalizeOldFormat:
    @pytest.fixture
    def old_df(self, spark):
        data = [
            ("2025/11/17 20:40:06", "0.12", "9.43", "Martin 70-71-150"),
            ("2025/11/17 20:35:51", "0.10", "10.31", "Corredoira 220-221-300"),
            ("2025/11/17 20:28:22", "4.93", "7.69", "Saray 1-31-51"),
        ]
        return spark.createDataFrame(data, ["Date", "Split", "Finish", "Comment"])

    def test_extracts_athlete_name(self, old_df):
        from src.orchestration.flows.sprint_trials.etl import _normalize_old_format
        result = _normalize_old_format(old_df)
        martin = result.filter("athlete_name = 'Martin'").first()
        assert martin is not None

    def test_extracts_distances(self, old_df):
        from src.orchestration.flows.sprint_trials.etl import _normalize_old_format
        result = _normalize_old_format(old_df)
        row = result.filter("athlete_name = 'Corredoira'").first()
        assert row["start_distance"] == 220
        assert row["split_distance"] == 221
        assert row["end_distance"] == 300

    def test_test_name_carrera_lanzada_when_start_gt_one(self, old_df):
        from src.orchestration.flows.sprint_trials.etl import _normalize_old_format
        result = _normalize_old_format(old_df)
        row = result.filter("athlete_name = 'Martin'").first()
        assert row["test_name"] == "carrera lanzada"

    def test_test_name_carrera_when_start_lte_one(self, old_df):
        from src.orchestration.flows.sprint_trials.etl import _normalize_old_format
        result = _normalize_old_format(old_df)
        row = result.filter("athlete_name = 'Saray'").first()
        assert row["test_name"] == "carrera"

    def test_handles_multi_word_athlete_name(self, spark):
        from src.orchestration.flows.sprint_trials.etl import _normalize_old_format
        data = [("2025/11/17", "0.12", "9.43", "Jose Maria 0-30-60")]
        df = spark.createDataFrame(data, ["Date", "Split", "Finish", "Comment"])
        result = _normalize_old_format(df)
        assert result.first()["athlete_name"] == "Jose Maria"

    def test_handles_extra_whitespace_in_comment(self, spark):
        from src.orchestration.flows.sprint_trials.etl import _normalize_old_format
        data = [("2025/11/17", "0.12", "9.43", "Martin  70-71-150")]
        df = spark.createDataFrame(data, ["Date", "Split", "Finish", "Comment"])
        result = _normalize_old_format(df)
        assert result.first()["athlete_name"] == "Martin"

    def test_output_columns(self, old_df):
        from src.orchestration.flows.sprint_trials.etl import _normalize_old_format
        result = _normalize_old_format(old_df)
        expected = {"Date", "Split", "Finish", "athlete_name", "test_name",
                    "start_distance", "split_distance", "end_distance"}
        assert set(result.columns) == expected
```

- [ ] **Step 2: Run tests to verify they fail**

```
uv run pytest tests/test_sprint_trials_etl.py::TestNormalizeOldFormat -v
```

Expected: FAIL — `_normalize_old_format` not found.

- [ ] **Step 3: Add `_normalize_old_format` to `etl.py`**

Add after the imports block (before `ALL_LAYERS`):

```python
_OLD_COMMENT_PATTERN = r"^(.+?)[ \t]+([0-9]+)-([0-9]+)-([0-9]+)$"


def _normalize_old_format(df):
    """Parse Comment field into athlete_name, distances, and test_name."""
    df = (
        df
        .withColumn("athlete_name",
                    sf.regexp_extract("Comment", _OLD_COMMENT_PATTERN, 1))
        .withColumn("start_distance",
                    sf.regexp_extract("Comment", _OLD_COMMENT_PATTERN, 2).cast("integer"))
        .withColumn("split_distance",
                    sf.regexp_extract("Comment", _OLD_COMMENT_PATTERN, 3).cast("integer"))
        .withColumn("end_distance",
                    sf.regexp_extract("Comment", _OLD_COMMENT_PATTERN, 4).cast("integer"))
        .withColumn(
            "test_name",
            sf.when(sf.col("start_distance") > 1, sf.lit("carrera lanzada"))
              .otherwise(sf.lit("carrera")),
        )
    )
    return df.select(
        "Date", "Split", "Finish",
        "athlete_name", "test_name",
        "start_distance", "split_distance", "end_distance",
    )
```

- [ ] **Step 4: Run tests to verify they pass**

```
uv run pytest tests/test_sprint_trials_etl.py::TestNormalizeOldFormat -v
```

Expected: all PASS

- [ ] **Step 5: Commit**

```bash
git add src/orchestration/flows/sprint_trials/etl.py tests/test_sprint_trials_etl.py
git commit -m "feat(sprint-trials): add _normalize_old_format helper with test_name derivation"
```

---

### Task 3: Add `_normalize_new_format` to `etl.py`

**Files:**
- Modify: `src/orchestration/flows/sprint_trials/etl.py`
- Test: `tests/test_sprint_trials_etl.py`

New-format rows: normalize `Test` name (fix typo), assign distances from `TABLA_DISTANCE_MAP`, warn on unmatched tests. Produces the same columns as `_normalize_old_format`.

- [ ] **Step 1: Write the failing tests**

Add a new class `TestNormalizeNewFormat` in `tests/test_sprint_trials_etl.py`:

```python
class TestNormalizeNewFormat:
    @pytest.fixture
    def new_df(self, spark):
        data = [
            ("Ari", "Carrera tabla standard",   "2026/04/17 20:23:05", "1.39", "2.82", ""),
            ("Ari", "Carrera tabla +2 apoyos",  "2026/04/17 20:51:15", "1.34", "2.78", ""),
            ("Ari", "Carre tabla -2 apoyos",    "2026/04/17 20:34:28", "1.44", "2.84", ""),
        ]
        return spark.createDataFrame(
            data, ["Athlete", "Test", "Date", "Split", "Finish", "Comment"]
        )

    def test_athlete_name_from_athlete_column(self, new_df):
        from src.orchestration.flows.sprint_trials.etl import _normalize_new_format
        result = _normalize_new_format(new_df, {"tabla": (-20, -10, 0)}, lambda _: None)
        assert all(r["athlete_name"] == "Ari" for r in result.collect())

    def test_carre_tabla_typo_fixed(self, new_df):
        from src.orchestration.flows.sprint_trials.etl import _normalize_new_format
        result = _normalize_new_format(new_df, {"tabla": (-20, -10, 0)}, lambda _: None)
        test_names = {r["test_name"] for r in result.collect()}
        assert "Carre tabla -2 apoyos" not in test_names
        assert "Carrera tabla -2 apoyos" in test_names

    def test_tabla_distances_applied(self, new_df):
        from src.orchestration.flows.sprint_trials.etl import _normalize_new_format
        result = _normalize_new_format(new_df, {"tabla": (-20, -10, 0)}, lambda _: None)
        for row in result.collect():
            assert row["start_distance"] == -20
            assert row["split_distance"] == -10
            assert row["end_distance"] == 0

    def test_unknown_test_sets_null_distances(self, spark):
        from src.orchestration.flows.sprint_trials.etl import _normalize_new_format
        data = [("Ari", "Unknown Test", "2026/04/17", "1.39", "2.82", "")]
        df = spark.createDataFrame(
            data, ["Athlete", "Test", "Date", "Split", "Finish", "Comment"]
        )
        result = _normalize_new_format(df, {"tabla": (-20, -10, 0)}, lambda _: None)
        row = result.first()
        assert row["start_distance"] is None
        assert row["split_distance"] is None
        assert row["end_distance"] is None

    def test_unknown_test_emits_warning(self, spark):
        from src.orchestration.flows.sprint_trials.etl import _normalize_new_format
        data = [("Ari", "Unknown Test", "2026/04/17", "1.39", "2.82", "")]
        df = spark.createDataFrame(
            data, ["Athlete", "Test", "Date", "Split", "Finish", "Comment"]
        )
        warnings: list[str] = []
        _normalize_new_format(df, {"tabla": (-20, -10, 0)}, warnings.append)
        assert len(warnings) == 1
        assert "Unknown Test" in warnings[0]

    def test_output_columns(self, new_df):
        from src.orchestration.flows.sprint_trials.etl import _normalize_new_format
        result = _normalize_new_format(new_df, {"tabla": (-20, -10, 0)}, lambda _: None)
        expected = {"Date", "Split", "Finish", "athlete_name", "test_name",
                    "start_distance", "split_distance", "end_distance"}
        assert set(result.columns) == expected
```

- [ ] **Step 2: Run tests to verify they fail**

```
uv run pytest tests/test_sprint_trials_etl.py::TestNormalizeNewFormat -v
```

Expected: FAIL — `_normalize_new_format` not found.

- [ ] **Step 3: Add `_normalize_new_format` to `etl.py`**

Add immediately after `_normalize_old_format`:

```python
def _normalize_new_format(df, distance_map, warn_fn):
    """Normalize Test name and assign distances from distance_map. Warn on unmatched tests."""
    df = df.withColumn(
        "test_name",
        sf.regexp_replace("Test", r"(?i)^Carre\s+tabla", "Carrera tabla"),
    ).withColumn("athlete_name", sf.col("Athlete"))

    start_expr = sf.lit(None).cast("integer")
    split_expr = sf.lit(None).cast("integer")
    end_expr   = sf.lit(None).cast("integer")
    for pattern, (start, split, end) in distance_map.items():
        cond = sf.lower(sf.col("test_name")).contains(pattern)
        start_expr = sf.when(cond, sf.lit(start)).otherwise(start_expr)
        split_expr = sf.when(cond, sf.lit(split)).otherwise(split_expr)
        end_expr   = sf.when(cond, sf.lit(end)).otherwise(end_expr)

    df = (
        df
        .withColumn("start_distance", start_expr)
        .withColumn("split_distance", split_expr)
        .withColumn("end_distance",   end_expr)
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
```

- [ ] **Step 4: Run tests to verify they pass**

```
uv run pytest tests/test_sprint_trials_etl.py::TestNormalizeNewFormat -v
```

Expected: all PASS

- [ ] **Step 5: Commit**

```bash
git add src/orchestration/flows/sprint_trials/etl.py tests/test_sprint_trials_etl.py
git commit -m "feat(sprint-trials): add _normalize_new_format with TABLA_DISTANCE_MAP and typo fix"
```

---

### Task 4: Update `_read_bronze` to union files individually

**Files:**
- Modify: `src/orchestration/flows/sprint_trials/etl.py`
- Test: `tests/test_sprint_trials_etl.py`

Reading all CSVs in one `.csv(files)` call infers schema from the first file, silently dropping columns from other formats. Reading individually and using `unionByName(allowMissingColumns=True)` ensures every column from every format is present.

- [ ] **Step 1: Write the failing test**

Add a new class `TestReadBronze` in `tests/test_sprint_trials_etl.py`:

```python
class TestReadBronze:
    def test_mixed_format_partition_preserves_all_columns(self, tmp_path, spark):
        """Both Athlete (new) and Comment (old) columns survive a mixed-format partition."""
        import csv
        partition = tmp_path / "sprint_trials" / "partition=20260418"
        partition.mkdir(parents=True)

        old_file = partition / "old.csv"
        with open(old_file, "w", newline="") as f:
            writer = csv.writer(f)
            writer.writerow(["Date", "Split", "Finish", "Comment"])
            writer.writerow(["2025/11/17 20:40:06", "0.12", "9.43", "Martin 70-71-150"])

        new_file = partition / "new.csv"
        with open(new_file, "w", newline="") as f:
            writer = csv.writer(f)
            writer.writerow(["Athlete", "Test", "Date", "Split", "Finish", "Comment"])
            writer.writerow(["Ari", "Carrera tabla standard", "2026/04/17", "1.39", "2.82", ""])

        import yaml, os
        config_path = tmp_path / "config.yaml"
        config_path.write_text(
            f"paths:\n  bronze: {str(tmp_path).replace(chr(92), '/')}\n"
        )

        from src.orchestration.flows.sprint_trials import etl as etl_mod
        original_bronze_dir = etl_mod._bronze_dir

        def _patched_bronze_dir():
            return str(tmp_path)

        etl_mod._bronze_dir = _patched_bronze_dir
        try:
            df = etl_mod._read_bronze(date="20260418")
            assert "Athlete" in df.columns
            assert "Comment" in df.columns
            assert df.count() == 2
        finally:
            etl_mod._bronze_dir = original_bronze_dir
```

- [ ] **Step 2: Run test to verify it fails**

```
uv run pytest tests/test_sprint_trials_etl.py::TestReadBronze -v
```

Expected: FAIL — old-format rows lose columns or new-format rows lose columns.

- [ ] **Step 3: Update `_read_bronze` in `etl.py`**

Replace the body of `_read_bronze` (the part that reads CSVs) with per-file union:

```python
def _read_bronze(date: Optional[str] = None):
    entity_dir = os.path.join(_bronze_dir(), "sprint_trials")
    if date:
        partition = os.path.join(entity_dir, f"partition={date}")
        if not os.path.isdir(partition):
            raise FileNotFoundError(
                f"No bronze partition for sprint_trials at {partition}"
            )
    else:
        if not os.path.isdir(entity_dir):
            raise FileNotFoundError(f"No bronze data for sprint_trials at {entity_dir}")
        partitions = sorted(
            [d for d in os.listdir(entity_dir) if d.startswith("partition=")],
            reverse=True,
        )
        if not partitions:
            raise FileNotFoundError(f"No bronze partitions found in {entity_dir}")
        partition = os.path.join(entity_dir, partitions[0])
        logger.info(f"[sprint_trials] Reading latest bronze partition: {partitions[0]}")

    files = [
        os.path.join(partition, f)
        for f in os.listdir(partition)
        if f.endswith(".csv")
    ]
    if not files:
        raise FileNotFoundError(f"No CSV files for sprint_trials in {partition}")

    spark = config.get_spark()
    read_opts = (
        spark.read
        .option("header", "true")
        .option("ignoreLeadingWhiteSpace", "true")
        .option("ignoreTrailingWhiteSpace", "true")
    )
    dfs = []
    for file_path in files:
        file_df = read_opts.csv(file_path)
        file_df = file_df.toDF(*[c.strip() for c in file_df.columns])
        dfs.append(file_df)

    result = dfs[0]
    for other in dfs[1:]:
        result = result.unionByName(other, allowMissingColumns=True)
    return result
```

- [ ] **Step 4: Run test to verify it passes**

```
uv run pytest tests/test_sprint_trials_etl.py::TestReadBronze -v
```

Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add src/orchestration/flows/sprint_trials/etl.py tests/test_sprint_trials_etl.py
git commit -m "fix(sprint-trials): read bronze files individually and union to handle mixed formats"
```

---

### Task 5: Update `_sprint_trials_silver` with format detection and normalization

**Files:**
- Modify: `src/orchestration/flows/sprint_trials/etl.py`
- Test: `tests/test_sprint_trials_etl.py`

- [ ] **Step 1: Write the failing tests**

Add a new class `TestSprintTrialsSilverIntegration` in `tests/test_sprint_trials_etl.py`:

```python
class TestSprintTrialsSilverIntegration:
    def test_unified_schema_from_old_format(self, spark):
        from src.orchestration.flows.sprint_trials.etl import _normalize_old_format
        from src.orchestration.flows.sprint_trials.queries import SPRINT_TRIALS_STEPS
        data = [("2025/11/17 20:40:06", "0.12", "9.43", "Martin 70-71-150")]
        df = spark.createDataFrame(data, ["Date", "Split", "Finish", "Comment"])
        normalized = _normalize_old_format(df)
        cast_step = SPRINT_TRIALS_STEPS["sprint_trials"]["silver"][0]
        result = cast_step.run(normalized, "sprint_trials")
        assert result.schema["split_time"].dataType.simpleString() == "double"
        assert result.schema["finish_time"].dataType.simpleString() == "double"
        assert "athlete_name" in result.columns
        assert "test_name" in result.columns

    def test_unified_schema_from_new_format(self, spark):
        from src.orchestration.flows.sprint_trials.etl import _normalize_new_format
        from src.orchestration.flows.sprint_trials.queries import SPRINT_TRIALS_STEPS, TABLA_DISTANCE_MAP
        data = [("Ari", "Carrera tabla standard", "2026/04/17 20:23:05", "1.39", "2.82", "")]
        df = spark.createDataFrame(
            data, ["Athlete", "Test", "Date", "Split", "Finish", "Comment"]
        )
        normalized = _normalize_new_format(df, TABLA_DISTANCE_MAP, lambda _: None)
        cast_step = SPRINT_TRIALS_STEPS["sprint_trials"]["silver"][0]
        result = cast_step.run(normalized, "sprint_trials")
        assert result.schema["split_time"].dataType.simpleString() == "double"
        assert result.schema["finish_time"].dataType.simpleString() == "double"
        assert result.first()["athlete_name"] == "Ari"
        assert result.first()["start_distance"] == -20

    def test_mixed_format_union_produces_all_rows(self, spark):
        from src.orchestration.flows.sprint_trials.etl import (
            _normalize_old_format, _normalize_new_format,
        )
        from src.orchestration.flows.sprint_trials.queries import TABLA_DISTANCE_MAP
        old_data = [("2025/11/17", "0.12", "9.43", "Martin 70-71-150")]
        new_data = [("Ari", "Carrera tabla standard", "2026/04/17", "1.39", "2.82", "")]
        old_df = spark.createDataFrame(old_data, ["Date", "Split", "Finish", "Comment"])
        new_df = spark.createDataFrame(
            new_data, ["Athlete", "Test", "Date", "Split", "Finish", "Comment"]
        )
        combined = _normalize_old_format(old_df).unionByName(
            _normalize_new_format(new_df, TABLA_DISTANCE_MAP, lambda _: None)
        )
        assert combined.count() == 2
        athletes = {r["athlete_name"] for r in combined.collect()}
        assert athletes == {"Martin", "Ari"}
```

- [ ] **Step 2: Run tests to verify they pass already**

```
uv run pytest tests/test_sprint_trials_etl.py::TestSprintTrialsSilverIntegration -v
```

These test the helper functions directly so they should pass already. If any fail, debug before continuing.

- [ ] **Step 3: Update `_sprint_trials_silver` in `etl.py`**

First, add `TABLA_DISTANCE_MAP` to the existing module-level `queries` import at the top of `etl.py`. Find the try/except block that imports `SPRINT_TRIALS_STEPS` and extend it:

```python
try:
    from .queries import SPRINT_TRIALS_STEPS, TABLA_DISTANCE_MAP
    ...
except Exception:
    from src.orchestration.flows.sprint_trials.queries import SPRINT_TRIALS_STEPS, TABLA_DISTANCE_MAP  # type: ignore
    ...
```

Then replace the body of `_sprint_trials_silver`:

```python
def _sprint_trials_silver(date: Optional[str] = None) -> Any:
    silver_steps = SPRINT_TRIALS_STEPS["sprint_trials"]["silver"]
    df = _read_bronze(date)
    if df.isEmpty():
        logger.warning("[sprint_trials] Bronze is empty — skipping Silver.")
        return df

    if "Athlete" not in df.columns:
        normalized = _normalize_old_format(df)
    else:
        old_df = df.filter(sf.col("Athlete").isNull())
        new_df = df.filter(sf.col("Athlete").isNotNull())
        normalized = _normalize_old_format(old_df).unionByName(
            _normalize_new_format(new_df, TABLA_DISTANCE_MAP, logger.warning)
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
    DeltaSink().run(normalized, table="silver.sprint_trials", mode="overwrite")
    logger.info(f"[sprint_trials] Silver: {row_count} rows")
    return normalized
```

- [ ] **Step 4: Commit**

```bash
git add src/orchestration/flows/sprint_trials/etl.py
git commit -m "feat(sprint-trials): update silver to detect and merge old/new CSV formats"
```

---

### Task 6: Update broken existing tests

**Files:**
- Modify: `tests/test_sprint_trials_etl.py`

The existing `TestSprintTrialsSilverSteps` tests that called `silver_steps[1]` (the old `DeriveStep`) now fail because silver has only one step. Replace them with tests against `_normalize_old_format`.

- [ ] **Step 1: Run the full test suite to see which tests fail**

```
uv run pytest tests/test_sprint_trials_etl.py -v
```

Note which tests fail. Expected failures: `test_derive_step_extracts_athlete_name`, `test_derive_step_extracts_distances`, `test_derive_step_handles_multi_word_name`, `test_derive_step_trims_extra_whitespace_in_comment`.

- [ ] **Step 2: Replace broken tests in `TestSprintTrialsSilverSteps`**

Remove these four methods from `TestSprintTrialsSilverSteps`:
- `test_derive_step_extracts_athlete_name`
- `test_derive_step_extracts_distances`
- `test_derive_step_handles_multi_word_name`
- `test_derive_step_trims_extra_whitespace_in_comment`

Update `test_cast_step_preserves_other_columns` to reflect the new normalized schema (no `Comment` column; has `athlete_name`, `test_name`):

```python
def test_cast_step_preserves_other_columns(self, spark):
    from src.orchestration.flows.sprint_trials.queries import SPRINT_TRIALS_STEPS
    from src.orchestration.flows.sprint_trials.etl import _normalize_old_format
    data = [("2025/11/17 20:40:06", "0.12", "9.43", "Martin 70-71-150")]
    raw = spark.createDataFrame(data, ["Date", "Split", "Finish", "Comment"])
    normalized = _normalize_old_format(raw)
    result = SPRINT_TRIALS_STEPS["sprint_trials"]["silver"][0].run(normalized, "sprint_trials")
    assert "Date" in result.columns
    assert "athlete_name" in result.columns
    assert "test_name" in result.columns
    assert "start_distance" in result.columns
```

Also update `test_cast_step_converts_split_and_finish_to_double` to use the normalized df as input:

```python
def test_cast_step_converts_split_and_finish_to_double(self, spark, sample_bronze_df):
    from src.orchestration.flows.sprint_trials.queries import SPRINT_TRIALS_STEPS
    from src.orchestration.flows.sprint_trials.etl import _normalize_old_format
    normalized = _normalize_old_format(sample_bronze_df)
    cast_step = SPRINT_TRIALS_STEPS["sprint_trials"]["silver"][0]
    result = cast_step.run(normalized, "sprint_trials")
    assert result.schema["split_time"].dataType.simpleString() == "double"
    assert result.schema["finish_time"].dataType.simpleString() == "double"
    assert "Split" not in result.columns
    assert "Finish" not in result.columns
```

- [ ] **Step 3: Run the full test suite to verify all tests pass**

```
uv run pytest tests/test_sprint_trials_etl.py -v
```

Expected: all PASS, no failures.

- [ ] **Step 4: Run the broader test suite to check for regressions**

```
uv run pytest tests/ -v
```

Expected: all PASS

- [ ] **Step 5: Commit**

```bash
git add tests/test_sprint_trials_etl.py
git commit -m "test(sprint-trials): update tests after DeriveStep removal and format merge"
```

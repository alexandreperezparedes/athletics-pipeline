# Sprint Trials Embedded Distance Extraction — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Extract `start_distance`, `split_distance`, `end_distance` directly from the test name when it contains an embedded `nn-nn-nn` pattern, keeping the existing `TABLA_DISTANCE_MAP` lookup as the fallback.

**Architecture:** A module-level regex constant matches the triple in the test name; embedded values take priority over the map; the map remains the default when no pattern is found; distances change type from `integer` to `double` in both normalizers to support decimals.

**Tech Stack:** PySpark 3.5.x, `pyspark.sql.functions as sf`, pytest

---

## Files

| File | Action |
|------|--------|
| `src/orchestration/flows/sprint_trials/etl.py` | Add `_TEST_DISTANCE_PATTERN`; update `_normalize_v2_format`; change V1 distance casts from `integer` → `double` |
| `tests/test_sprint_trials_etl.py` | Add `TestNormalizeV2FormatEmbeddedDistances` class |

---

## Task 1: Write failing tests for embedded distance extraction

**Files:**
- Modify: `tests/test_sprint_trials_etl.py`

- [ ] **Step 1: Add the new test class at the end of `tests/test_sprint_trials_etl.py`**

Append this class after the existing `TestReadBronze` class (before `TestSprintTrialsGoldMetrics`):

```python
class TestNormalizeV2FormatEmbeddedDistances:
    def _run(self, spark, test_name, distance_map=None):
        if distance_map is None:
            distance_map = {"tabla": (-20, -10, 0)}
        data = [("Ari", test_name, "2026/04/21", "1.0", "2.0", "")]
        df = spark.createDataFrame(
            data, ["Athlete", "Test", "Date", "Split", "Finish", "Comment"]
        )
        from src.orchestration.flows.sprint_trials.etl import _normalize_v2_format
        return _normalize_v2_format(df, distance_map, lambda _: None).first()

    def test_positive_integers_embedded(self, spark):
        row = self._run(spark, "Carrera 0-30-60")
        assert row["start_distance"] == 0.0
        assert row["split_distance"] == 30.0
        assert row["end_distance"] == 60.0

    def test_float_and_negative_embedded(self, spark):
        row = self._run(spark, "Carrera tabla standard -18.2--2-0")
        assert abs(row["start_distance"] - (-18.2)) < 1e-6
        assert row["split_distance"] == -2.0
        assert row["end_distance"] == 0.0

    def test_three_digit_numbers_embedded(self, spark):
        row = self._run(spark, "Sprint --120--100-0")
        assert row["start_distance"] == -120.0
        assert row["split_distance"] == -100.0
        assert row["end_distance"] == 0.0

    def test_embedded_takes_priority_over_map(self, spark):
        # "tabla" is in the map (-20,-10,0) but the name also has an explicit triple
        row = self._run(spark, "Carrera tabla 0-30-60")
        assert row["start_distance"] == 0.0
        assert row["split_distance"] == 30.0
        assert row["end_distance"] == 60.0

    def test_no_pattern_falls_back_to_map(self, spark):
        row = self._run(spark, "Carrera tabla standard")
        assert row["start_distance"] == -20.0
        assert row["split_distance"] == -10.0
        assert row["end_distance"] == 0.0

    def test_unknown_test_still_null_when_no_pattern_and_no_map(self, spark):
        row = self._run(spark, "Unknown Test", distance_map={})
        assert row["start_distance"] is None
        assert row["split_distance"] is None
        assert row["end_distance"] is None
```

- [ ] **Step 2: Run the new tests to confirm they all fail**

```bash
uv run pytest tests/test_sprint_trials_etl.py::TestNormalizeV2FormatEmbeddedDistances -v
```

Expected: all 6 tests FAIL (the embedded logic does not exist yet).

---

## Task 2: Implement embedded distance extraction

**Files:**
- Modify: `src/orchestration/flows/sprint_trials/etl.py`

- [ ] **Step 1: Add the pattern constant at module level**

Insert after the `_V1_COMMENT_PATTERN` line (line 37):

```python
_TEST_DISTANCE_PATTERN = r"(-{0,2}[\d.]+)-(-{0,2}[\d.]+)-(-{0,2}[\d.]+)"
```

So the top of the constants block reads:

```python
_V1_COMMENT_PATTERN = r"^(.+?)[ \t]+([0-9]+)-([0-9]+)-([0-9]+)$"
_TEST_DISTANCE_PATTERN = r"(-{0,2}[\d.]+)-(-{0,2}[\d.]+)-(-{0,2}[\d.]+)"
```

- [ ] **Step 2: Replace `_normalize_v2_format` with the updated implementation**

Replace the entire function (lines 64–102) with:

```python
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

    embedded_start = sf.regexp_replace(raw1, "^--", "-").cast("double")
    embedded_split = sf.regexp_replace(raw2, "^--", "-").cast("double")
    embedded_end   = sf.regexp_replace(raw3, "^--", "-").cast("double")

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

- [ ] **Step 3: Change V1 distance casts from `integer` to `double`**

In `_normalize_v1_format`, the three `.cast("integer")` calls for distances (lines ~46–50) must become `.cast("double")`:

```python
def _normalize_v1_format(df):
    df = (
        df
        .withColumn("athlete_name",
                    sf.regexp_extract("Comment", _V1_COMMENT_PATTERN, 1))
        .withColumn("start_distance",
                    sf.regexp_extract("Comment", _V1_COMMENT_PATTERN, 2).cast("double"))
        .withColumn("split_distance",
                    sf.regexp_extract("Comment", _V1_COMMENT_PATTERN, 3).cast("double"))
        .withColumn("end_distance",
                    sf.regexp_extract("Comment", _V1_COMMENT_PATTERN, 4).cast("double"))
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

- [ ] **Step 4: Run the new tests to confirm they now pass**

```bash
uv run pytest tests/test_sprint_trials_etl.py::TestNormalizeV2FormatEmbeddedDistances -v
```

Expected: all 6 tests PASS.

---

## Task 3: Verify no regressions

**Files:** none changed

- [ ] **Step 1: Run the full test suite**

```bash
uv run pytest tests/test_sprint_trials_etl.py -v
```

Expected: all tests PASS. In particular:
- `TestNormalizeV1Format` — V1 distance assertions like `== 220` still pass (Python `int == float` is `True`)
- `TestNormalizeV2Format` — existing tabla map assertions like `== -20` still pass
- `TestSprintTrialsGoldMetrics` — gold metric assertions unaffected

---

## Task 4: Commit

- [ ] **Step 1: Stage and commit**

```bash
git add src/orchestration/flows/sprint_trials/etl.py
git add tests/test_sprint_trials_etl.py
git commit -m "feat(sprint-trials): extract distances from embedded nn-nn-nn pattern in test name"
```

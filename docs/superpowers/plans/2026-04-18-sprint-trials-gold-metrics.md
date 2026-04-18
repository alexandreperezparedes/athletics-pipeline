# Sprint Trials Gold Metrics Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add 11 derived metrics (time, distance, velocity, acceleration, pacing) to the sprint trials gold layer using the existing `DeriveStep` infrastructure.

**Architecture:** A single `DeriveStep` with 11 `DerivedSpec` entries is added to the gold step list in `queries.py`. `DeriveStep.run` applies them sequentially via `sf.expr`, so later specs can reference columns produced by earlier ones. No new classes, no new files.

**Tech Stack:** PySpark 3.5.x, `sf.expr` (Spark SQL expression strings), pytest

---

## File Map

| File | Change |
|---|---|
| `src/orchestration/flows/sprint_trials/queries.py` | Add `DerivedSpec`, `DeriveStep` imports; populate gold step list |
| `tests/test_sprint_trials_etl.py` | Add `TestSprintTrialsGoldMetrics` class; update `test_gold_steps_list_is_empty` |

---

### Task 1: Write failing gold metrics tests

**Files:**
- Modify: `tests/test_sprint_trials_etl.py`

- [ ] **Step 1: Add the test class and fixture at the end of `tests/test_sprint_trials_etl.py`**

Append this class (do not touch existing tests yet):

```python
class TestSprintTrialsGoldMetrics:
    @pytest.fixture
    def silver_df(self, spark):
        data = [
            # standing start: carrera, 0→30→60 m, split=4.0s finish=7.0s
            ("2025/11/17 20:40:06", 4.0,  7.0,  "Martin",  "carrera",               0,   30,  60),
            # flying start: tabla, -20→-10→0 m, split=1.39s finish=2.82s
            ("2026/04/17 20:23:05", 1.39, 2.82, "Ari",     "Carrera tabla standard", -20, -10,   0),
            # null distances: unrecognised test
            ("2026/04/17 20:30:00", 1.5,  3.0,  "Unknown", "Unknown Test",          None, None, None),
        ]
        return spark.createDataFrame(
            data,
            ["Date", "split_time", "finish_time", "athlete_name", "test_name",
             "start_distance", "split_distance", "end_distance"],
        )

    @pytest.fixture
    def gold_df(self, silver_df):
        from src.orchestration.flows.sprint_trials.queries import SPRINT_TRIALS_STEPS
        gold_step = SPRINT_TRIALS_STEPS["sprint_trials"]["gold"][0]
        return gold_step.run(silver_df, "sprint_trials")

    def test_all_derived_columns_present(self, gold_df):
        expected = {
            "second_split_time", "first_segment_distance", "second_segment_distance",
            "total_distance", "velocity_split", "velocity_finish", "velocity_average",
            "acceleration", "split_ratio", "velocity_gain", "velocity_gain_pct",
        }
        assert expected.issubset(set(gold_df.columns))

    def test_standing_start_time_and_distance(self, gold_df):
        from pytest import approx
        row = gold_df.filter("athlete_name = 'Martin'").first()
        assert row["second_split_time"] == approx(3.0)
        assert row["first_segment_distance"] == 30
        assert row["second_segment_distance"] == 30
        assert row["total_distance"] == 60

    def test_standing_start_velocities(self, gold_df):
        from pytest import approx
        row = gold_df.filter("athlete_name = 'Martin'").first()
        # first: 30m / 4.0s = 7.5, second: 30m / 3.0s = 10.0, avg: 60m / 7.0s
        assert row["velocity_split"]   == approx(7.5,          rel=1e-3)
        assert row["velocity_finish"]  == approx(10.0,         rel=1e-3)
        assert row["velocity_average"] == approx(60.0 / 7.0,  rel=1e-3)

    def test_standing_start_acceleration_and_pacing(self, gold_df):
        from pytest import approx
        row = gold_df.filter("athlete_name = 'Martin'").first()
        # acceleration: (10.0 - 7.5) / (7.0 / 2) = 2.5 / 3.5
        assert row["acceleration"]     == approx(2.5 / 3.5,   rel=1e-3)
        assert row["split_ratio"]      == approx(4.0 / 7.0,   rel=1e-3)
        assert row["velocity_gain"]    == approx(2.5,          rel=1e-3)
        assert row["velocity_gain_pct"] == approx(2.5 / 7.5 * 100, rel=1e-3)

    def test_flying_start_time_and_distance(self, gold_df):
        from pytest import approx
        row = gold_df.filter("athlete_name = 'Ari'").first()
        assert row["second_split_time"]       == approx(1.43,  rel=1e-3)
        assert row["first_segment_distance"]  == 10
        assert row["second_segment_distance"] == 10
        assert row["total_distance"]          == 20

    def test_flying_start_velocities(self, gold_df):
        from pytest import approx
        row = gold_df.filter("athlete_name = 'Ari'").first()
        assert row["velocity_split"]   == approx(10.0 / 1.39,  rel=1e-3)
        assert row["velocity_finish"]  == approx(10.0 / 1.43,  rel=1e-3)
        assert row["velocity_average"] == approx(20.0 / 2.82,  rel=1e-3)

    def test_flying_start_negative_acceleration(self, gold_df):
        from pytest import approx
        row = gold_df.filter("athlete_name = 'Ari'").first()
        v_split  = 10.0 / 1.39
        v_finish = 10.0 / 1.43
        assert row["acceleration"] == approx((v_finish - v_split) / (2.82 / 2), rel=1e-3)
        assert row["acceleration"] < 0  # athlete is decelerating in measured zone

    def test_null_distances_propagate_nulls(self, gold_df):
        row = gold_df.filter("athlete_name = 'Unknown'").first()
        for col in ("first_segment_distance", "second_segment_distance", "total_distance",
                    "velocity_split", "velocity_finish", "velocity_average",
                    "acceleration", "velocity_gain", "velocity_gain_pct"):
            assert row[col] is None, f"Expected {col} to be null for unknown test"
        # time-only columns still work
        assert row["second_split_time"] == 1.5
        assert row["split_ratio"]       == 0.5
```

- [ ] **Step 2: Update `test_gold_steps_list_is_empty` to expect a DeriveStep**

In the existing `TestSprintTrialsSilverSteps` class, replace:

```python
    def test_gold_steps_list_is_empty(self):
        from src.orchestration.flows.sprint_trials.queries import SPRINT_TRIALS_STEPS
        assert SPRINT_TRIALS_STEPS["sprint_trials"]["gold"] == []
```

with:

```python
    def test_gold_steps_has_one_derive_step(self):
        from src.orchestration.flows.sprint_trials.queries import SPRINT_TRIALS_STEPS
        from src.etl.steps import DeriveStep
        gold_steps = SPRINT_TRIALS_STEPS["sprint_trials"]["gold"]
        assert len(gold_steps) == 1
        assert isinstance(gold_steps[0], DeriveStep)
```

- [ ] **Step 3: Run new tests to confirm they fail**

```bash
uv run pytest tests/test_sprint_trials_etl.py::TestSprintTrialsGoldMetrics -v
```

Expected: all tests in `TestSprintTrialsGoldMetrics` fail with `IndexError` or `AssertionError` because the gold step list is still empty.

Also run the renamed test to confirm it fails:

```bash
uv run pytest tests/test_sprint_trials_etl.py::TestSprintTrialsSilverSteps::test_gold_steps_has_one_derive_step -v
```

Expected: FAIL — gold list is still `[]`.

---

### Task 2: Implement the DeriveStep in queries.py

**Files:**
- Modify: `src/orchestration/flows/sprint_trials/queries.py`

- [ ] **Step 1: Replace the file content with the following**

```python
"""Sprint Trials — step definitions per layer."""
try:
    from ....etl.steps import CastSpec, CastStep, DerivedSpec, DeriveStep
except Exception:
    from src.etl.steps import CastSpec, CastStep, DerivedSpec, DeriveStep  # type: ignore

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
            ]),
        ],
    }
}
```

- [ ] **Step 2: Run gold metrics tests**

```bash
uv run pytest tests/test_sprint_trials_etl.py::TestSprintTrialsGoldMetrics -v
```

Expected: all 9 tests PASS.

- [ ] **Step 3: Run updated silver step test**

```bash
uv run pytest tests/test_sprint_trials_etl.py::TestSprintTrialsSilverSteps::test_gold_steps_has_one_derive_step -v
```

Expected: PASS.

---

### Task 3: Run full test suite and commit

**Files:** none (verification only)

- [ ] **Step 1: Run the full test suite**

```bash
uv run pytest tests/test_sprint_trials_etl.py -v
```

Expected: all tests PASS, no regressions.

- [ ] **Step 2: Commit**

```bash
git add src/orchestration/flows/sprint_trials/queries.py tests/test_sprint_trials_etl.py
git commit -m "feat(sprint-trials): add gold metrics step with velocity, acceleration and pacing columns"
```

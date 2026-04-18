# Sprint Trials Gold Metrics — Design Spec

**Date:** 2026-04-18
**Branch:** feat/etl-sprint-trials
**Status:** Approved

## Problem

The silver layer currently outputs `split_time` and `finish_time` but nothing derived from them. Coaches need per-segment velocities, acceleration, and pacing diagnostics to evaluate athlete performance.

## Inputs (silver columns)

| Column | Type | Description |
|---|---|---|
| `split_time` | double | Time from start gate to split gate (s) |
| `finish_time` | double | Time from start gate to finish gate (s) |
| `start_distance` | integer | Start position (m, can be negative for tabla tests) |
| `split_distance` | integer | Split gate position (m) |
| `end_distance` | integer | Finish gate position (m) |
| `test_name` | string | e.g. "carrera", "carrera lanzada", "Carrera tabla standard" |

## Approach

Add a `DeriveStep` to the gold step list in `src/orchestration/flows/sprint_trials/queries.py`. `DeriveStep` evaluates Spark SQL expressions sequentially via `sf.expr`, so later specs can reference columns produced by earlier ones. No new step classes or functions are needed.

## Derived columns

Applied in this order so each expression can reference previous results:

| Column | Expression | Unit | Notes |
|---|---|---|---|
| `second_split_time` | `finish_time - split_time` | s | Duration of second segment |
| `first_segment_distance` | `split_distance - start_distance` | m | |
| `second_segment_distance` | `end_distance - split_distance` | m | |
| `total_distance` | `end_distance - start_distance` | m | |
| `velocity_split` | `first_segment_distance / split_time` | m/s | Avg speed over first segment |
| `velocity_finish` | `second_segment_distance / second_split_time` | m/s | Avg speed over second segment |
| `velocity_average` | `total_distance / finish_time` | m/s | Avg speed over full run |
| `acceleration` | `(velocity_finish - velocity_split) / (finish_time / 2)` | m/s² | See note below |
| `split_ratio` | `split_time / finish_time` | — | Fraction of run time in first half |
| `velocity_gain` | `velocity_finish - velocity_split` | m/s | Speed delta between segments |
| `velocity_gain_pct` | `(velocity_finish - velocity_split) / velocity_split * 100` | % | Relative speed change |

### Acceleration interpretation by test type

The acceleration formula is valid for all test types, but coaches should read it differently:

- **"carrera" (standing start):** positive value = athlete is still building speed. Represents the classic acceleration phase.
- **"carrera lanzada" / "carrera tabla" (flying start):** athlete enters the measured zone already at speed. Acceleration ≈ 0 means top speed is maintained; negative means onset of fatigue or deceleration. This is still a meaningful coaching diagnostic.

The `test_name` column is available alongside these metrics to enable per-test-type interpretation.

### Null propagation

If `start_distance`, `split_distance`, or `end_distance` is null (unrecognised test name in v2 format), all derived distance and velocity columns will be null. This is correct behaviour — no special handling is needed.

## Files changed

- `src/orchestration/flows/sprint_trials/queries.py` — add `DeriveStep` + `DerivedSpec` to gold step list
- `tests/test_sprint_trials_etl.py` — add gold metrics tests

## Testing

Unit tests will cover:
- All 11 derived columns are present after the gold step runs
- Correct values for a standing-start row (v1 format)
- Correct values for a flying-start row (v2 / tabla format)
- Null propagation when distances are null

# Sprint Trials Dual-Format Merge Design

**Date:** 2026-04-18
**Branch:** feat/etl-sprint-trials

## Problem

The Sprint Trials app now exports a new CSV format. Both old and new format files land in the same bronze partition and must be unified into a single silver schema.

### Old format (4 columns)

```
Date, Split, Finish, Comment
2025/11/17 20:40:06, 0.12, 9.43, Martin 70-71-150
```

- `Comment` encodes athlete name and distances: `<name> <start>-<split>-<end>`
- No explicit athlete or test name columns

### New format (6 columns)

```
Athlete, Test, Date, Split, Finish, Comment
Ari, Carrera tabla standard, 2026/04/17 20:23:05, 1.39, 2.82,
```

- `Athlete` and `Test` are explicit columns
- `Comment` is always empty
- Test name may contain typos (e.g. `"Carre tabla"` instead of `"Carrera tabla"`)

## Unified Silver Schema

| Column | Type | Source |
|---|---|---|
| `Date` | string (raw) | both formats |
| `split_time` | double | `Split` cast |
| `finish_time` | double | `Finish` cast |
| `athlete_name` | string | Comment regex (old) / `Athlete` (new) |
| `test_name` | string | derived from `start_distance` (old) / `Test` normalized (new) |
| `start_distance` | integer | Comment regex (old) / static map (new) |
| `split_distance` | integer | Comment regex (old) / static map (new) |
| `end_distance` | integer | Comment regex (old) / static map (new) |

## Design

### Format detection

Format is detected row-by-row by checking whether the `Athlete` column is null.

Spark's CSV reader infers schema from the first file in the list — if old and new format files share a partition, columns from the minority format are silently dropped. To avoid this, `_read_bronze` is updated to read each CSV file individually and union them with `unionByName(allowMissingColumns=True)`. Old-format rows will have `Athlete = null` and `Test = null` after the union.

### Static distance map (new format)

Defined in `queries.py` as a module-level dict mapping a lowercase substring pattern to `(start_distance, split_distance, end_distance)`:

```python
TABLA_DISTANCE_MAP: dict[str, tuple[int, int, int]] = {
    "tabla": (-20, -10, 0),
}
```

At silver time, each new-format row's `test_name` (lowercased) is checked against each key in order. First match wins. If no key matches, distances are set to `null` and a `logger.warning` is emitted with the unrecognized test name.

### Test name normalization (new format)

Applied before distance lookup:

- `regexp_replace(Test, "(?i)^Carre tabla", "Carrera tabla")` → fixes the known typo
- Result is used as `test_name`

### Old-format test name derivation

Derived from `start_distance` after Comment parsing:

- `start_distance > 1` → `test_name = "carrera lanzada"`
- `start_distance <= 1` → `test_name = "carrera"`

### Silver pipeline changes (`_sprint_trials_silver` in `etl.py`)

1. Read bronze DataFrame (unchanged — `_read_bronze` stays as-is, relies on `mergeSchema`)
2. Split into `old_df` (where `Athlete` is null) and `new_df` (where `Athlete` is not null)
3. Apply old-format parsing to `old_df`: Comment regex → athlete_name, distances; derive test_name
4. Apply new-format parsing to `new_df`: normalize Test name → test_name; athlete_name from Athlete; distances from `TABLA_DISTANCE_MAP`; warn on unmatched tests
5. Union both into unified schema (select only the target columns)
6. Run existing `CastStep` (Split → split_time, Finish → finish_time)
7. Dedup, add `_layer` / `_validated_at`, write to `silver.sprint_trials`

### `queries.py` changes

- Remove the old `DeriveStep` that extracted from Comment (now handled inline in step 3/4 above)
- Keep `CastStep` for Split/Finish
- Add `TABLA_DISTANCE_MAP` constant

## Error handling

- New-format rows with a test name not matching any key in `TABLA_DISTANCE_MAP`: distances are `null`, a warning is logged with the test name. Data is kept.
- Old-format rows where Comment does not match the regex: `athlete_name` and distances are empty/null (existing behaviour).

## Files changed

- `src/orchestration/flows/sprint_trials/etl.py` — `_read_bronze` updated to union files individually; `_sprint_trials_silver` extended with format detection and normalization
- `src/orchestration/flows/sprint_trials/queries.py` — add `TABLA_DISTANCE_MAP`, simplify `SPRINT_TRIALS_STEPS`

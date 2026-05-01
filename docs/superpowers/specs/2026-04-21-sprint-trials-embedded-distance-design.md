# Sprint Trials: Embedded Distance Extraction from Test Name

**Date:** 2026-04-21
**Status:** Approved

## Problem

V2 format rows resolve distances exclusively via `TABLA_DISTANCE_MAP`. Test names that contain
an explicit `start-split-end` distance triple (e.g. `"Carrera tabla standard -18.2--2-0"`) are
not parsed — distances fall through to null and trigger an unrecognised-test warning.

## Goal

Extract `start_distance`, `split_distance`, `end_distance` directly from the test name when the
`nn-nn-nn` pattern is present, keeping the existing map-lookup as the default fallback when the
pattern is absent.

## Encoding convention

Numbers are separated by a single `-`. A negative number is encoded as:

- **First position:** leading single dash, e.g. `-18.2`
- **Second / third position:** double dash prefix, e.g. `--2`, `--120`

The convention is unambiguous because the separator is always a single `-`, so `--` can only mean
"negative sign on the following number".

Numbers may be integers or decimals of any digit length.

Examples:

| Raw segment    | Decoded values          |
|----------------|-------------------------|
| `0-30-60`      | 0, 30, 60               |
| `-18.2--2-0`   | -18.2, -2, 0            |
| `--120--100-0` | -120, -100, 0           |
| `70-71-150`    | 70, 71, 150             |

## Regex

```
(-{0,2}[\d.]+)-(-{0,2}[\d.]+)-(-{0,2}[\d.]+)
```

- `-{0,2}` — zero, one, or two leading dashes
- `[\d.]+` — one or more digit/dot characters (handles integers and decimals of any length)

After extracting each group, `regexp_replace("^--", "-")` converts a double-dash prefix to a
negative sign. A single leading dash (first position) is left unchanged.

## Priority

```
embedded pattern found in test_name  →  use extracted distances
        ↓ else
TABLA_DISTANCE_MAP lookup             →  use mapped distances  (existing default)
        ↓ else
null + warning                        →  unchanged behaviour
```

The map remains the default for test names that carry no distance triple.

## Type change

`start_distance`, `split_distance`, `end_distance` change from `integer` to `double` in both
normalizers to accommodate decimal values. All existing comparisons (`== -20`, `== 220`, etc.)
remain valid — Python and PySpark both handle `int == float` correctly.

## Files changed

| File | Change |
|------|--------|
| `src/orchestration/flows/sprint_trials/etl.py` | Add `_TEST_DISTANCE_PATTERN` constant; update `_normalize_v2_format` to try embedded extraction before map lookup; change V1 distance casts to `double` |
| `tests/test_sprint_trials_etl.py` | Add `TestNormalizeV2FormatEmbeddedDistances` class with cases: positive integers, float + negative, 3-digit numbers, embedded takes priority over map, no-pattern falls back to map |

## Out of scope

- V1 format (`_normalize_v1_format`) — already extracts distances from the `Comment` field; no change needed beyond the `double` cast
- `TABLA_DISTANCE_MAP` values — remain integers; Spark promotes them to `double` automatically in the `when` chain

# Athletes dimension flow + cross-flow lookup

**Status:** Design accepted, awaiting implementation plan
**Date:** 2026-04-26

## Goal

Replace the legacy demo flow (`athletes` / `events` / `performances` over `data/sample/`) with a real `AthletesFlow` that produces the canonical athlete dimension. Make `athlete_id` the join key across all three pipelines, retire `athlete_name` from gold-layer output, and remove the demo scaffolding (`DataIngestor`, `DataValidator`, `DataTransformer`, `DataExporter`, `build_flow()` factory, `athletics_etl.py`, `--entity` and `--prefect` subcommands).

## Non-goals

- Backfilling historical gold data with the new schema. Gold tables are recomputed in-place.
- Fuzzy name matching. The roster's `aliases` column is the only matching surface; unmatched names are warned and assigned `athlete_id = NULL`.
- Multi-roster support. Single roster file at `data/raw/athletes/athletes.csv`.

## Architecture

```
                    ┌────────────────────────────────────────────┐
                    │            AthletesFlow                    │
                    │                                            │
data/raw/athletes/  │  bronze   RawFileIngestor("athletes")      │
  athletes.csv  ───►│  silver   alias lookup table               │ → silver.athletes
                    │  gold     dimension table                  │ → gold.athletes
                    └─────────────────────┬──────────────────────┘
                                          │ silver.athletes used
                                          │ as alias→id lookup
                       ┌──────────────────┴──────────────────┐
                       ▼                                     ▼
            ┌────────────────────┐                ┌────────────────────┐
            │  SprintTrialsFlow  │                │      AdrFlow       │
            │   gold step:       │                │   gold step:       │
            │   LookupStep       │                │   LookupStep       │
            │   drops athlete_   │                │   drops <name>     │
            │   name             │                │   field            │
            └────────────────────┘                └────────────────────┘
```

Three flows registered in `src/orchestration/flows/__init__.py::_REGISTRY` (in this order): `AthletesFlow`, `SprintTrialsFlow`, `AdrFlow`. Each is independently invokable via subcommand. There is no implicit "run-all" — `flows` with no subcommand prints help.

`AthletesFlow` mirrors `SprintTrialsFlow`: `RawFileIngestor` for bronze, `DeltaSink` for silver and gold, generic Step composition driven by `queries.py`.

## Schemas

### `silver.athletes` — alias lookup table

One row per `(athlete_id, alias)` pair. An athlete with `name`, `name_viz`, `full_name`, `lastname`, plus N aliases produces ≥1 + N rows (after dedup on `(athlete_id, alias_normalized)`).

| column | type | notes |
|---|---|---|
| `athlete_id` | int | foreign key to `gold.athletes.id` |
| `alias` | string | original alias text — e.g. `"Alex"`, `"Alex Smith"`, `"ali smith"` |
| `alias_normalized` | string | output of `normalize_name(alias)` — lowercase, accent-stripped, single-spaced, trimmed |
| `alias_source` | string | which roster column produced it: `name_viz` / `full_name` / `name` / `lastname` / `name_lastname` (concat) / `aliases` |
| `_layer`, `_validated_at` | metadata | standard medallion metadata |

### `gold.athletes` — dimension table

One row per registered athlete.

| column | type | source |
|---|---|---|
| `id` | int | `roster.id` |
| `full_name` | string | `roster.full_name` |
| `name_viz` | string | `roster.name_viz` (display short name) |
| `name` | string | `roster.name` |
| `lastname` | string (nullable) | `roster.lastname` — some athletes have only one name |
| `gender_short` | string | `roster.gender_short` |
| `gender` | string | `roster.gender` |
| `year` | int (nullable) | `roster.year` (birth year, may be unknown) |
| `profile` | string (nullable) | `roster.profile` — Sprinter / Jumper / Middle distance / NULL |
| `_layer`, `_transformed_at` | metadata | standard medallion metadata |

`aliases` is **not** in gold. It lives as exploded rows in `silver.athletes`.

### `gold.sprint_trials` — schema change

- **Drop:** `athlete_name`
- **Add:** `athlete_id` (int, nullable when unmatched)

### `gold.adr_<collection>` — schema change

For each ADR collection that carries an athlete name field:

- **Drop:** the existing name column (exact name TBD per collection during implementation — flagged as a sub-task in this spec)
- **Add:** `athlete_id` (int, nullable when unmatched)

Identifying the exact name field per collection (`encoder_sessions`, `jumping_sessions`, `progress`, `velocity_profiles`) requires inspecting current silver schemas. The implementation plan will enumerate these.

## CSV format change

The current `data/raw/athletes/athletes.csv` stores aliases as a Python-`repr` string of a list (e.g. `"['ali smith']"`). This is not parseable by Spark CSV reader without custom logic. Replace with a **pipe-separated** string in a column renamed `aliases`:

```
id;name_viz;full_name;name;lastname;gender_short;gender;year;profile;aliases
1;Alex;Alex Smith;Alex;Smith;F;Female;2000;Jumper;ali smith
2;Maria;Maria García;Maria;García;F;Female;2001;Sprinter;mari g|maru
3;Sam;Sam;Sam;;M;Male;;Jumper;sammy
4;Robin;Robin Lee;Robin;Lee;M;Male;1998;Middle distance;rob l|robbie
5;Pat;Pat;Pat;;F;Female;;;
```

- Empty cell → no aliases.
- Single alias → bare string.
- Multiple aliases → `alias1|alias2|alias3`.
- Pipe character is safe — never appears in athlete names.
- No CSV-level escaping required.

## New components

### `LookupStep` — generic dimension lookup

Added to `src/etl/steps.py` alongside `CastStep`, `DeriveStep`, etc.

```python
class LookupStep(Step):
    """Generic dimension lookup. Joins df against a Spark catalog table by key,
    attaches one or more columns, optionally normalizes both sides of the key,
    and warns/nulls/drops/fails on unmatched left-side rows."""
    def __init__(
        self,
        target: str,                    # e.g. "silver.athletes"
        left_on: str,                   # e.g. "athlete_name"
        right_on: str,                  # e.g. "alias_normalized"
        attach: List[str],              # e.g. ["athlete_id"]
        normalize: bool = True,         # apply normalize_name to left side before join
        on_miss: str = "warn",          # "warn" | "null" | "drop" | "fail"
        drop_left: bool = True,         # drop left_on column after join
    ): ...
```

Behavior of `on_miss`:

- `"warn"` — keep row, set attached cols to NULL, log distinct unmatched left-side values once per run.
- `"null"` — keep row, set attached cols to NULL, no log.
- `"drop"` — filter out unmatched rows.
- `"fail"` — raise if any row is unmatched.

### `ExplodeArrayStep` — flat array → rows

New generic step. Complements existing `ExplodeStep` (which handles JSON-rows of arrays-of-arrays).

```python
class ExplodeArrayStep(Step):
    """Explodes a flat array column: one row per element. Empty/null arrays
    produce zero rows (uses Spark's default explode semantics, which drop nulls
    — use explode_outer if needed in future)."""
    def __init__(self, source: str, alias: str): ...
```

### `UnpivotStep` — wide → long

New generic step. Stacks several columns into `(var_name, value)` rows.

```python
class UnpivotStep(Step):
    """Wide-to-long reshape. For each row, emit one output row per value column,
    with (var_name_col, value_col) populated."""
    def __init__(
        self,
        id_columns: List[str],          # columns to keep as-is on every output row
        value_columns: List[str],       # columns to stack
        var_name: str = "variable",     # name of the new column holding the source column name
        value_name: str = "value",      # name of the new column holding the value
    ): ...
```

### `normalize_name(s)` utility

Lives in `src/utils/text.py`.

- Lowercase
- NFKD-decompose and strip combining marks (accent removal: `García` → `garcia`, `López` → `lopez`)
- Collapse runs of whitespace to single spaces
- Trim

Used by `LookupStep` and by the alias-generation pipeline in athletes silver.

### `AthletesFlow`

New file: `src/orchestration/flows/athletes/etl.py`. Mirrors the shape of `src/orchestration/flows/sprint_trials/etl.py`.

Bronze:
- `RawFileIngestor("athletes", raw_base, bronze_base)`
- Reads `data/raw/athletes/*.csv`, hash-tracks against `bronze.raw_ingestion_log`, copies new files to `data/bronze/athletes/partition=YYYYMMDD/`.

Silver:
- `CSVConnector` reads the bronze partition (date-aware, same pattern as `sprint_trials._read_bronze`).
- Inline helper `_explode_aliases(df)` produces a per-alias-row DataFrame:
  1. `SplitArrayStep` on `aliases` with separator `|` → array column.
  2. `ExplodeArrayStep` on the array → one row per alias, tagged with `alias_source = "aliases"`.
  3. `UnpivotStep` on the original df with `id_columns=["id"]`, `value_columns=["name_viz", "full_name", "name", "lastname"]`, `var_name="alias_source"`, `value_name="alias"` → one row per name column.
  4. Concat with `name + " " + lastname` → tagged `alias_source = "name_lastname"`.
  5. Union all four. Drop NULL/empty `alias`.
- `DeriveStep` adds `alias_normalized = normalize_name(alias)`.
- Dedup on `(athlete_id, alias_normalized)`.
- Stamp metadata, write to `silver.athletes` (append mode, same as `silver.sprint_trials`).

Gold:
- Built from **bronze**, not silver — silver is the exploded per-alias form, which is the wrong grain for the dim table. The two layers are siblings, both derived from bronze.
- Re-read bronze CSV via `CSVConnector` (same call as silver uses).
- Apply `CastStep` for types (`id` → int, `year` → int) and column selection (drops `aliases`, keeps everything else).
- Stamp metadata, write to `gold.athletes` (overwrite mode).

`queries.py` defines `ATHLETES_STEPS = {"athletes": {"silver": [...], "gold": [...]}}` in the same shape as `SPRINT_TRIALS_STEPS`.

### `Dependant` cascade declaration

Added to `src/orchestration/core/base_flow.py`.

```python
@dataclass
class Dependant:
    flow_factory: Callable[[], "BaseFlow"]   # deferred to avoid circular imports at registration time
    triggered_by_layer: str                   # "silver" — when this upstream layer rebuilds...
    layers_to_run: List[str]                  # ["gold"]   — ...run these on the dependant
```

`BaseFlow.dependants: List[Dependant] = []` (default empty).

`AthletesFlow.dependants`:
```python
[
    Dependant(lambda: SprintTrialsFlow(), triggered_by_layer="silver", layers_to_run=["gold"]),
    Dependant(lambda: AdrFlow(),          triggered_by_layer="silver", layers_to_run=["gold"]),
]
```

Cascade activation:
- `BaseFlow.run()` returns the set of layers it actually executed.
- After `run()` completes, the flow inspects `self.dependants` and for each entry where `triggered_by_layer ∈ executed_layers`, calls `dependant.flow_factory().run(layers=dependant.layers_to_run)`.
- Under Prefect, the dependant's `run()` is `@flow`-wrapped → automatic subflow composition (parent-child shown in the Prefect UI).
- Without Prefect, plain Python calls.

## CLI behavior

| Command | Behavior |
|---|---|
| `flows athletes` | athletes (bronze + silver + gold), then sprint-trials (gold), then adr (gold) |
| `flows athletes --layer bronze` | athletes bronze only — no cascade (silver wasn't touched) |
| `flows athletes --layer silver` | athletes silver, then sprint-trials (gold), then adr (gold) |
| `flows athletes --layer gold` | athletes gold only — no cascade |
| `flows sprint-trials` | sprint-trials only (`dependants = []`) |
| `flows sprint-trials --layer gold` | sprint-trials gold only. Errors at LookupStep if `silver.athletes` is missing. |
| `flows adr` | adr only (`dependants = []`) |
| `flows` | prints help, exits with non-zero |

## Wiring `LookupStep` into existing flows

### `SPRINT_TRIALS_STEPS["sprint_trials"]["gold"]`

Append:
```python
LookupStep(
    target="silver.athletes",
    left_on="athlete_name",
    right_on="alias_normalized",
    attach=["athlete_id"],
    on_miss="warn",
)
```

This drops `athlete_name` from the gold output (since `drop_left=True`).

### `ADR_STEPS[<collection>]["gold"]`

For each collection with an athlete-name field (TBD per collection during planning), append the equivalent `LookupStep` with `left_on` set to that collection's name field.

## Removals

| File / chunk | Reason |
|---|---|
| `src/orchestration/flows/athletics_etl.py` | demo only |
| `src/orchestration/core/builder.py::build_flow()` | only caller is `athletics_etl.py` |
| `src/etl/ingest.py` (entire file) | demo only — real flows use `RawFileIngestor` or connectors directly |
| `src/etl/validate.py` (entire file) | demo only |
| `src/etl/transform.py` (entire file) | demo only |
| `src/etl/export.py` (entire file) | demo only |
| `src/etl/__init__.py` re-exports | nothing exports anything once the demo helpers are gone |
| `src/utils/schema.py` + `configs/schema.json` | already unused |
| `data/sample/{athletes,events,performances}_sample.csv` | replaced by `data/raw/athletes/athletes.csv` |
| `_run_pipeline` + `run`/`prefect` subcommands in `flows/__init__.py` | demo only |
| `scripts/prefect_start.sh` | runs the demo |
| `tests/test_etl.py` (DataIngestor / Validator / Transformer / Exporter tests) | tests demo classes |
| `processing` / `validation` / `logging` blocks in `configs/config.yaml` | already unused |

What stays: `BaseFlow`, `_wrap_as_task` / `_wrap_as_flow` (used by `BaseFlow.make_task`), Prefect conditional imports, `RawFileIngestor`, all connectors, all sinks, generic Step library + new `LookupStep` / `ExplodeArrayStep` / `UnpivotStep`, `DeltaSink`, `JSONSink`, DDL, `tests/test_connectors.py`, `tests/test_steps.py`.

## DDL

`src/orchestration/ddl/silver.py` — add `silver.athletes` schema.
`src/orchestration/ddl/gold.py` — add `gold.athletes` schema; update `gold.sprint_trials` schema (drop `athlete_name`, add `athlete_id`); update each `gold.adr_<collection>` schema accordingly.

The existing `--evolution` and `--reset` paths must handle the schema change. Since gold tables are written in `overwrite` mode by both flows, the simplest path is `--reset` then re-run; document this in the migration notes.

## Tests

### New tests

- `tests/test_steps.py` (or new `tests/test_lookup_step.py`):
  - `LookupStep` happy path: matched rows get `attach` columns populated.
  - `LookupStep` `on_miss="warn"`: keeps unmatched rows with NULL attached cols, logs distinct unmatched values once.
  - `LookupStep` `on_miss="null"`, `"drop"`, `"fail"` modes.
  - `LookupStep` `normalize=True` matches across case/accent variants.
  - `LookupStep` `drop_left=False` keeps the left-side column.
  - `ExplodeArrayStep`: flat array → rows, empty array → zero rows.
  - `UnpivotStep`: wide → long with id_columns preserved.
- `tests/test_athletes_flow.py`:
  - `_explode_aliases` on `data/raw/athletes/athletes.csv` produces the expected (id, alias, alias_source) rows for known examples.
  - `gold.athletes` row count equals roster row count (one row per `id` in the source CSV).
  - `silver.athletes.alias_normalized` strips accents (`García` → `garcia`).
- `tests/test_text.py`:
  - `normalize_name` covers lowercase, accent-strip, whitespace collapse, trim.
- Integration test (in `tests/test_athletes_flow.py` or a new `tests/test_cascade.py`):
  - Tiny synthetic `silver.sprint_trials` with mixed matched + unmatched names.
  - Run `SprintTrialsFlow.run(layers=["gold"])` after seeding `silver.athletes`.
  - Confirm `gold.sprint_trials` has correct `athlete_id`, NULL for unmatched, warning logged.

### Tests removed

- `tests/test_etl.py` — most of it (DataValidator / DataTransformer / DataExporter / DataIngestor tests). Keep only any tests that exercise generic Steps via the public ABC.

## Sub-tasks identified during design

1. **Identify the athlete-name field in each ADR collection's silver schema.** Required to wire `LookupStep` into `ADR_STEPS[<collection>]["gold"]`. Inspect `silver.adr_encoder_sessions`, `silver.adr_jumping_sessions`, `silver.adr_progress`, `silver.adr_velocity_profiles`.
2. **Migrate the existing CSV.** Convert `data/raw/athletes/athletes.csv` from `other_full_names` Python-list format to `aliases` pipe-separated format.

## Open questions

None blocking. Sub-tasks above are tracked for the implementation plan.

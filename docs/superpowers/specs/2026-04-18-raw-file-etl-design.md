# Raw File ETL Design

**Date:** 2026-04-18
**Status:** Approved

## Overview

A generic file-watching ETL for CSV sources that have no API — files are dropped into `data/raw/<source>/`, and on each run only new files (not yet ingested) are promoted to bronze. From bronze the standard medallion stack applies: bronze → silver → gold.

The first concrete source is `sprint_trials`. The generic infrastructure is reusable for any future file-drop source.

---

## Section 1: Generic Infrastructure

### `src/etl/raw_ingestor.py` — `RawFileIngestor`

Responsibilities:
- Scan `data/raw/<source>/` for all files
- Compute SHA-256 of full file content for each file
- Query `bronze.raw_ingestion_log` for known hashes under this source
- Copy only new files (hash not in log) to `data/bronze/<source>/partition=YYYYMMDD/<filename>`, preserving the original file format
- Append one row per ingested file to the ingestion log

The class is generic: it takes `source` as a constructor argument and works for any file-drop source.

### `bronze.raw_ingestion_log` — shared Delta table

A single table across all file-drop sources. Schema:

| column | type | notes |
|---|---|---|
| `source` | string | e.g. `sprint_trials` |
| `file_name` | string | original filename |
| `file_hash` | string | SHA-256 of full file content |
| `ingested_at` | timestamp | time of ingestion run |
| `partition_date` | string | `YYYYMMDD` of the bronze partition written |
| `row_count` | long | number of rows written to bronze |

**Idempotency:** re-running never double-ingests. A file already present in the log (matched by `source` + `file_hash`) is skipped regardless of filename.

**Hash rationale:** Full SHA-256 on file content. Files are expected to be small (KB–MB range), so full hashing is fast and unambiguous. Partial hashing was considered and rejected as unnecessarily complex for this file size range.

---

## Section 2: Per-source structure (`sprint_trials`)

Mirrors `src/orchestration/flows/adr/` exactly:

```
src/orchestration/flows/sprint_trials/
    __init__.py
    queries.py      ← Step definitions (silver + gold)
    etl.py          ← layer functions, pipeline, CLI, Prefect flow
```

### `queries.py`

Defines `SPRINT_TRIALS_STEPS` — same dict shape as `ADR_STEPS`:

```python
SPRINT_TRIALS_STEPS = {
    "sprint_trials": {
        "silver": [
            CastStep([...]),        # type casts on numeric columns
            # deduplication handled inline in _sprint_trials_silver
            DeriveStep([...]),      # parse comment → structured columns
        ],
        "gold": [],                 # reserved for future aggregations
    }
}
```

### Silver steps (in order)

1. **Type casts** — cast numeric columns to appropriate types via `CastStep`
2. **Deduplication** — `dropDuplicates()` on the full row (inline in the silver function, not a Step)
3. **Comment parsing** — regex on `comment` column matching pattern `<athlete name> <start>-<split>-<end>` where the name and distances are separated by a single space, and the three distances are separated by hyphens (e.g. `John Smith 0-30-60`). Distances are integer meter values from the run's starting point. Produces four new columns:
   - `athlete_name` (string)
   - `start_distance` (integer)
   - `split_distance` (integer)
   - `end_distance` (integer)

### Gold steps

Empty for now. Reserved for future aggregations (e.g. best times per athlete, per distance).

### `etl.py`

Four functions following the ADR pattern:

- `_sprint_trials_bronze(source)` — delegates entirely to `RawFileIngestor`
- `_sprint_trials_silver(date=None)` — reads latest (or specified) bronze partition, runs silver steps, writes `silver.sprint_trials` Delta (overwrite)
- `_sprint_trials_gold(df, ...)` — runs gold steps, writes `gold.sprint_trials` Delta (overwrite)
- `_sprint_trials_pipeline(layers, date, export)` — orchestrates the three above

All wrapped with `_wrap_as_task` / `_wrap_as_flow` from `src/orchestration/core/builder`.

---

## Section 3: Data flow

```
data/raw/sprint_trials/*.csv
    ↓  RawFileIngestor
       - SHA-256 hash per file
       - skip files already in bronze.raw_ingestion_log
       - copy new files + append to log
data/bronze/sprint_trials/partition=YYYYMMDD/<filename>.csv
    ↓  _sprint_trials_silver
       - read bronze partition (latest or --date)
       - cast types
       - drop duplicates
       - parse comment → athlete_name, start_distance, split_distance, end_distance
       - write Delta: silver.sprint_trials (overwrite)
Delta: silver.sprint_trials
    ↓  _sprint_trials_gold
       - (no steps yet)
       - write Delta: gold.sprint_trials (overwrite)
Delta: gold.sprint_trials
```

### Re-run behaviour

- **Bronze:** skips already-ingested files (hash in log). Safe to run repeatedly.
- **Silver/Gold:** always overwrite from the latest bronze partition unless `--date` is passed. Deterministic.

---

## CLI usage

```bash
# Full pipeline
uv run python -m src.orchestration.flows.sprint_trials.etl

# Specific layers
uv run python -m src.orchestration.flows.sprint_trials.etl --layer bronze
uv run python -m src.orchestration.flows.sprint_trials.etl --layer silver gold

# Specific date partition
uv run python -m src.orchestration.flows.sprint_trials.etl --layer silver gold --date 20261101
```

---

## Out of scope

- Schema validation (JSON Schema) for sprint_trials — can be added later following the existing `configs/schema.json` pattern
- Gold aggregations — reserved, empty step list for now
- Support for Excel files in `data/raw/sprint_trials/` — CSV only for this source

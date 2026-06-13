# DDL Evolution Guide

This guide explains how to use schema evolution safely in this project.

## What `--evolution` Does

- Reads silver/gold contract columns from `src/orchestration/ddl/tables.py`.
- Auto-applies only safe additive changes (`ALTER TABLE ... ADD COLUMNS`).
- Applies manual declarative operations from `src/orchestration/ddl/evolution.py` (`MANUAL_CHANGES`).
- Supports guarded manual type casts that reject unconvertible values before changing a table.
- Never auto-drops columns.
- Never auto-executes inferred renames.

## Quick Start

1. Preview changes first:

```bash
uv run python -m src.orchestration.ddl --evolution --dry-run
```

2. If output looks correct, apply:

```bash
uv run python -m src.orchestration.ddl --evolution
```

The same workflow is available in Prefect as `schema-evolution/local`. Its
deployment defaults to `dry_run=true`; set it to `false` to apply the planned
changes.

## Rename vs Add (Strict-Safety Strategy)

Auto mode can detect likely rename candidates, but it does not execute them.

- `CONFIRMED` rename: very high confidence signal, proposal only.
- `POSSIBLE` rename: medium confidence signal, review needed.
- Low confidence: treated as normal add.

If you intended a rename, you must add an explicit manual change in `MANUAL_CHANGES`.

Example:

```python
{
    "id": "silver_adr_progress_rename_fecha_to_record_date_v01",
    "table": "silver.adr_progress",
    "op": "rename_column",
    "params": {"old": "fecha", "new": "record_date"},
}
```

## Recommended Workflow

### 1) Adding a new column

1. Add the column to the table contract in `tables.py`.
2. Run `--evolution --dry-run` and confirm only add-column actions.
3. Run `--evolution` to apply.

### 2) Renaming a column

1. Update the target column name in `tables.py`.
2. Add a `rename_column` entry to `MANUAL_CHANGES` in `evolution.py`.
3. Run `--evolution --dry-run` and verify the planned rename.
4. Run `--evolution` to apply.

### 3) Table properties change

1. Add a `set_tblproperties` manual change.
2. Run dry-run, then apply.

### 4) Changing a column type

1. Update the target type in `tables.py`.
2. Add a `set_tblproperties` change enabling Delta column mapping.
3. Add a guarded `cast_column` change with the target type and conversion expression.
4. Run dry-run, then apply.

The cast operation validates all non-null values first. If any value cannot be
converted, the evolution run fails before mutating the table. Successful casts
use a temporary typed column and can resume after an interrupted run.

## Reading the Summary

The evolution summary includes:

- `auto_applied/auto_planned/auto_skipped`
- `manual_applied/manual_planned/manual_skipped`
- `rename_confirmed_proposed`
- `rename_possible_flagged`
- `rename_ambiguous_rejected`
- `warnings`

Use warnings as a review trigger before applying in production.

## Reset vs Evolution

- `uv run python -m src.orchestration.ddl --reset`: drops all tables in `silver` and `gold`, keeps the databases.
- `uv run python -m src.orchestration.ddl --evolution`: evolves existing table schemas.

`--reset` is destructive for table data and should be used carefully.

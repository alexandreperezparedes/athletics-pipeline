# Delta Lake as Default Storage

**Date:** 2026-04-16
**Status:** Approved

## Summary

Replace the inline CSV side-effects in the Silver and Gold ETL layers with Delta Lake named tables. Export to flat files (CSV, Excel, JSON) becomes optional and is controlled by a Prefect flow parameter.

## Motivation

Currently `validate.py` and `transform.py` write timestamped CSV files to `data/silver/` and `data/gold/` as internal side-effects. These files are not queryable, accumulate indefinitely, and are not the right format for downstream use. Delta Lake named tables registered in the Hive catalog are a better default: they are versioned, queryable via Spark SQL, and are the natural format for the medallion architecture.

## Data Flow

```
Source file (CSV / Excel / JSONL)
  → ingest()    → Bronze write  (source-native: CSV for athletics, JSONL for ADR)
  → validate()  → Silver write  (Delta: silver.<entity>)
  → transform() → Gold write    (Delta: gold.<entity>)
  → [export()]  → CSV / Excel / JSON  (only when export=True in Prefect UI)
```

Both the athletics CSV pipeline and the ADR Firebase pipeline follow this same shape.

## Table Naming

Two-level namespace (`database.table`) using the Hive/Derby metastore:

- Layer is the database: `silver`, `gold`
- Source prefix disambiguates ADR collections from athletics entities

| Pipeline  | Silver                        | Gold                        |
|-----------|-------------------------------|-----------------------------|
| Athletics | `silver.athletes`             | `gold.athletes`             |
|           | `silver.events`               | `gold.events`               |
|           | `silver.performances`         | `gold.performances`         |
| ADR       | `silver.adr_training_sessions`| `gold.adr_training_sessions`|
|           | `silver.adr_progress`         | `gold.adr_progress`         |
|           | `silver.adr_velocity_profiles`| `gold.adr_velocity_profiles`|

This naming is already used in `adr_etl.py`. Migration to Unity Catalog later requires only prepending a catalog name.

## Changes per Component

### `src/etl/validate.py`
- Remove the `toPandas().to_csv(...)` write at the end of `validate_data`.
- `validate_data` returns a pure DataFrame. No storage knowledge.

### `src/etl/transform.py`
- Remove the `toPandas().to_csv(...)` write at the end of `transform_data`.
- `transform_data` returns a pure DataFrame. No storage knowledge.

### `src/etl/ingest.py`
- No change. Bronze write (`write_to_bronze=True`) stays as-is — source-native format is correct.

### `src/etl/export.py`
- Remove `DataExporter.export_to_delta()` — Delta is no longer an export format.
- `export_data()` keeps CSV, Excel, JSON formats only.

### `src/orchestration/flows.py` — `_run_pipeline`
- Add `DeltaSink().run(df_silver, table=f"silver.{entity}")` after `validate_data`.
- Add `DeltaSink().run(df_gold, table=f"gold.{entity}")` after `transform_data`.
- Add `export: bool = False` parameter — when `True`, calls `export_data()` at the end.
- When wrapped as a Prefect flow, `export` is exposed as a toggle in the Prefect UI.

### `src/orchestration/adr_etl.py`
- `_adr_silver` and `_adr_gold` already call `DeltaSink` — no change needed there.
- Add `export: bool = False` parameter to `_adr_pipeline` and `adr_etl_flow`.
- When `export=True`, write Gold DataFrames to JSON via `JSONSink` (consistent with existing ADR export pattern).

## Prefect UI Parameter

Prefect exposes typed flow parameters as form fields when triggering a run from the UI — equivalent to Databricks widgets. Defining `export: bool = False` on the flow function renders as a checkbox in the trigger form.

## Out of Scope

- Partitioning strategy for Delta tables (can be added later per entity).
- Cleanup of existing timestamped CSV files in `data/bronze/`, `data/silver/`, `data/gold/`.
- Migration to Unity Catalog.

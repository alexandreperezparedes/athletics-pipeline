# Connector Refactor: Native Format Output + Generic Sink Partitioning

**Date:** 2026-04-09
**Branch:** feature/pyspark-migration

## Problem

API-based source connectors (Firebase, REST API) fetch data as JSON records but are forced to convert them to a Spark DataFrame in `run()`. When the destination is a file (e.g., bronze JSONL), the flow immediately converts the DataFrame back to JSON — a pointless round-trip. Additionally, partition path construction is scattered ad-hoc across flows rather than being a reusable sink capability.

Example in `adr_etl.py`:
- `FirebaseConnector.run()` converts `List[Dict]` → Spark DF (via RDD)
- `_save_jsonl()` converts Spark DF → Pandas → JSONL file
- The intermediate Spark representation is never used

## Goals

1. API connectors return their native format (`List[Dict]`) from `run()`, removing the Spark conversion.
2. File sinks handle both `DataFrame` and `List[Dict]` inputs.
3. File sinks support generic Hive-style partitioning (`key=value/`) with date partitioning as the default.
4. The ADR bronze layer writes JSONL directly without Spark; silver reads from JSONL into Spark and writes Delta.

## Out of Scope

- File-based connectors (CSV, Excel, Delta) — they still return `DataFrame` from `run()`.
- `DeltaSink` — Delta handles its own partitioning via `partitionBy`.

---

## Architecture

### Source connectors

**`SourceConnector` base** (`src/connectors/sources/base.py`):
- `run()` return type annotation changes from `DataFrame` to `Any`.
- No behavioural change.

**`RestApiConnector`** (`src/connectors/sources/rest_api.py`):
- `run()` removes the Spark conversion block (`sparkContext.parallelize` + `spark.read.json`).
- `run()` returns `List[Dict]` directly: `authenticate()` → `fetch_records()` → return records.
- `FirebaseConnector` is unaffected (it only implements `authenticate` and `fetch_records`).

File-based connectors (`CSVConnector`, `ExcelConnector`, `DeltaConnector`) are untouched.

### Sink connectors

**`SinkConnector` base** (`src/connectors/sinks/base.py`):
- `run()` first argument type changes from `DataFrame` to `Any`.
- Adds a `_resolve_path(destination, partitions)` helper that builds the final path:
  - `partitions` is a `dict` of `{key: value}` pairs → appended as `key=value/` Hive-style segments.
  - `partitions=None` → no partitioning, destination used as-is.
  - Default sentinel → `{"date": datetime.now().strftime("%Y%m%d")}` generated at call time.

**`JSONSink`** (`src/connectors/sinks/json.py`):
- Calls `_resolve_path` at the start of `run()`.
- Two write paths based on input type:
  - `List[Dict]`: write each record as a JSON line with `json.dumps` — no Spark, no Pandas.
  - `DataFrame`: existing `toPandas().to_json()` path (fallback).

**`CSVSink`, `ExcelSink`**: unchanged — the helper is available on the base class but not applied until there is a concrete use case.

**`DeltaSink`**: unchanged.

### Sink partitioning interface

```python
# Default — auto date partition applied: destination/date=yyyymmdd/
sink.run(data, destination)

# Custom partitions
sink.run(data, destination, partitions={"entity": "athletes", "date": "20260409"})

# No partitioning
sink.run(data, destination, partitions=None)
```

The sentinel pattern is used so the default is computed at call time (avoids mutable default argument issues):

```python
_DEFAULT_PARTITIONS = object()

def run(self, data: Any, destination: str, partitions=_DEFAULT_PARTITIONS, **kwargs) -> str:
    if partitions is _DEFAULT_PARTITIONS:
        partitions = {"date": datetime.now().strftime("%Y%m%d")}
    path = self._resolve_path(destination, partitions)
    ...
```

`destination` is always a **full file path** (e.g. `bronze/adr_entrenamientos_120000.jsonl`). `_resolve_path` splits it into `(directory, filename)`, inserts the partition segments between them, and rejoins:

```
bronze/adr_entrenamientos_120000.jsonl  +  {"partition": "20260409"}
→ bronze/partition=20260409/adr_entrenamientos_120000.jsonl
```

---

## ADR flow changes (`src/orchestration/adr_etl.py`)

### `_adr_bronze`

Before:
```python
connector = FirebaseConnector(...)
df = connector.run(collection)          # List[Dict] → Spark DF (unnecessary)
df = df.withColumn("_layer", ...)       # metadata via Spark
_save_jsonl(df, path, collection)       # Spark DF → Pandas → JSONL
```

After:
```python
connector = FirebaseConnector(...)
records = connector.run(collection)     # returns List[Dict] directly
ts = datetime.now().isoformat()
records = [
    {**r, "_layer": "bronze", "_ingest_timestamp": ts, "_source": "adr_firebase"}
    for r in records
]
ts = datetime.now().strftime("%H%M%S")
dest = os.path.join(_bronze_dir(), f"adr_{collection}_{ts}.jsonl")
JSONSink().run(records, dest, partitions={"partition": datetime.now().strftime("%Y%m%d")})
```

- `_save_jsonl` helper is deleted.
- Bronze layer returns the written file path instead of a DataFrame.
- Metadata fields (`_layer`, `_ingest_timestamp`, `_source`) are added to records as plain dict keys.

### `_adr_silver`

- No longer accepts an in-memory DataFrame from bronze.
- Always reads from bronze JSONL via `_read_bronze()` → Spark DataFrame.
- Applies silver ETL and writes Delta table — unchanged from current behaviour.

### `_adr_pipeline`

- The `bronze_df if bronze_df is not None else _read_bronze(...)` shortcut is removed.
- Silver always calls `_read_bronze()`, making the layers true storage-boundary handoffs.
- `_read_bronze` and `_bronze_dir` helpers are unchanged.

---

## Data flow summary

```
FirebaseConnector.run()     → List[Dict]
  ↓  (metadata enrichment in _adr_bronze)
JSONSink.run()              → JSONL file  (bronze/partition=yyyymmdd/)
  ↓
_read_bronze()              → Spark DataFrame  (spark.read.json)
  ↓  (silver ETL)
DeltaSink.run()             → Delta table  (silver.adr_{collection})
  ↓  (gold ETL)
DeltaSink.run()             → Delta table  (gold.adr_{collection})
```

---

## Files changed

| File | Change |
|------|--------|
| `src/connectors/sources/base.py` | Return type `Any` |
| `src/connectors/sources/rest_api.py` | `run()` returns `List[Dict]`, remove Spark conversion |
| `src/connectors/sinks/base.py` | `data: Any`, add `_resolve_path` + sentinel default |
| `src/connectors/sinks/json.py` | Dual write path, call `_resolve_path` |
| `src/orchestration/adr_etl.py` | Bronze/silver/pipeline refactor, delete `_save_jsonl` |

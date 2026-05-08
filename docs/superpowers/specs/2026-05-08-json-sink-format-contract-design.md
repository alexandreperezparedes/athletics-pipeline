# JSON Sink Format Contract Design

## Context

The `feat/export-sync-website` branch adds profile-aware exports and an `export-sync` flow for publishing static website data. Website exports use canonical `.json` filenames such as `athletes.json`, `sprint_trials.json`, `adr_encoder.json`, and `adr_jumping.json`.

That branch also changes `JSONSink` globally from JSON Lines output to JSON array output. This solves the website export format, but it changes every existing `JSONSink` caller, including bronze ingestion paths that write `.jsonl` files.

## Problem

`JSONSink` currently has two incompatible consumers:

- Bronze/raw pipeline files prefer JSONL for readability, streaming-style writes, and Spark-friendly ingestion.
- Website export files need standard JSON arrays because the browser fetches and parses them as static JSON documents.

Changing the sink default to JSON array makes exports work, but risks silently writing JSON arrays into `.jsonl` bronze paths. The sink needs an explicit format contract.

## Decision

Add an explicit output format option to `JSONSink` and keep JSONL as the default.

Recommended API:

```python
JSONSink().run(data, destination)                         # JSONL default
JSONSink().run(data, destination, format="jsonl")         # explicit JSONL
JSONSink().run(data, destination, format="json")          # JSON array
```

Website export callsites must pass `format="json"` explicitly:

```python
JSONSink().run(gold_df, dest, partitions=None, format="json")
```

Bronze callsites remain unchanged and keep JSONL behavior by default:

```python
JSONSink().run(batch, dest, partitions={"partition": partition_date})
```

## Branch Ownership

Make this change in `feat/export-sync-website` before merging that branch to `main`.

That branch owns the export feature and introduced the global sink behavior change. Fixing the writer contract there prevents `main` from inheriting a hidden regression.

Downstream feature branches, such as `feat/rfea-ranking-scraper`, should later adopt the same explicit export pattern for their own website/export JSON outputs.

## Components

`src/connectors/sinks/json.py`

- Add a `format` keyword argument.
- Supported values: `"jsonl"` and `"json"`.
- Default: `"jsonl"`.
- For list input:
  - `jsonl`: write one JSON object per line.
  - `json`: write a single JSON array.
- For Spark DataFrame input:
  - `jsonl`: call `to_json(..., orient="records", lines=True)`.
  - `json`: call `to_json(..., orient="records", lines=False)`.
- Raise `ValueError` for unsupported formats.

Export callsites in `feat/export-sync-website`

- `src/orchestration/flows/athletes/etl.py`
- `src/orchestration/flows/sprint_trials/etl.py`
- `src/orchestration/flows/adr/etl.py`

Each export call should pass `format="json"`.

`export-sync`

- No format change needed.
- It only copies already-generated `.json` files into `website/data/`.

## Data Flow

Bronze/raw flow:

```text
source records
  -> JSONSink default format=jsonl
  -> data/bronze/.../*.jsonl
  -> Spark JSON reader
```

Website export flow:

```text
gold DataFrame
  -> JSONSink format=json
  -> data/export/<profile>/*.json
  -> export-sync copies files
  -> website/data/*.json
```

## Error Handling

- Invalid `format` values raise `ValueError` before writing.
- Existing partition behavior remains unchanged.
- Existing `partitions=None` behavior for flat export files remains unchanged.

## Testing

Add or update tests to cover:

- List input writes JSONL by default.
- List input writes JSON array with `format="json"`.
- Spark DataFrame input writes JSONL by default.
- Spark DataFrame input writes JSON array with `format="json"`.
- Export flow callsites pass `format="json"` for website files.
- ADR bronze `.jsonl` output remains JSONL.

## Non-Goals

- Do not change canonical export filenames; website exports stay `.json`.
- Do not change `export-sync`; it remains a file copier.
- Do not introduce a separate sink class unless the single-sink format option becomes hard to maintain.
- Do not rely only on filename extension inference. Explicit callsite intent is preferred.

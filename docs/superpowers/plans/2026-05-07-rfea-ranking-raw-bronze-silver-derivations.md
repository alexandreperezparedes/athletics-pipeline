# RFEA Ranking Raw Bronze + Silver Filters Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Make RFEA bronze ingestion store only raw source rows plus operational metadata, move `latest.json` state artifacts out of the bronze entity path, and make silver derive scope/filter fields from `filters` instead of top-level bronze columns.

**Architecture:** Bronze becomes a single current-format contract: raw ranking table headers are preserved exactly, `filters` remains the only serialized scope payload, and crawler state files live under the separate `rfea_ranking_state` area. Silver becomes the normalization layer that parses `filters`, derives analytics fields from that parsed payload, and joins canonical athlete ids without keeping backward-compat shims for deleted bronze formats.

**Tech Stack:** Python, requests, PySpark, Spark SQL expressions, Delta Lake, pytest.

---

## Current Problem Summary

- Bronze rows currently contain both raw source headers like `CLUB` and normalized scope fields like `club`.
- `src/connectors/sources/json.py` uses `spark.read.json(...)`, which treats JSON columns case-insensitively during schema inference.
- That makes `CLUB` and `club` collide before silver transformations run, producing `[COLUMN_ALREADY_EXISTS] The column 'club' already exists`.
- The current plan must not preserve old bronze compatibility. The user removed prior bronze files and wants to reingest with one clean contract.
- Operational artifacts such as `filters_by_season/latest.json`, `filters_ingest_status/latest.json`, and other `latest.json` state files should not live under the raw bronze entity directory.

## File Structure

**Modify:**
- `src/connectors/sources/rfea_ranking.py`
- `src/orchestration/flows/rfea_ranking/etl.py`
- `src/orchestration/flows/rfea_ranking/queries.py`
- `tests/test_rfea_ranking_connector.py`
- `tests/test_rfea_ranking_flow.py`
- `docs/superpowers/plans/2026-05-07-rfea-ranking-raw-bronze-silver-derivations.md`

**Check but likely no schema change required:**
- `src/orchestration/ddl/tables.py`

## Target Contracts

### Bronze row contract

Bronze rows should keep only:
- raw ranking table headers exactly as delivered, including fields like `ATLETA`, `MARCA`, `CLUB`, `F.N.`, `FED.`, `PAÍS`, `POS.`, `CIUDAD`, `FECHA`
- crawler-added operational fields required to process the row:
  - `athlete_id`
  - `event_name`
  - `source_url`
  - `page_number`
  - `filters`
  - `fetched_at`
  - `scope_key`
  - `row_hash`

Bronze rows should not add top-level normalized filter columns such as:
- `season`
- `style`
- `style_label`
- `category_key`
- `category_label`
- `master`
- `gender`
- `gender_label`
- `type`
- `type_label`
- `event`
- `event_label`
- `event_variant`
- `fed`
- `club`
- `foreign`
- `wind`
- `circuito`
- `crono`

### Operational artifact contract

All mutable JSON state artifacts should live under `data/bronze/rfea_ranking_state/`, not inside `data/bronze/rfea_ranking/`.

Expected paths after implementation:
- `data/bronze/rfea_ranking_state/latest.json`
- `data/bronze/rfea_ranking_state/filters_by_season/latest.json`
- `data/bronze/rfea_ranking_state/filters_ingest_status/latest.json`
- `data/bronze/rfea_ranking_state/athlete_base/latest.json`

### Silver contract

Silver should derive these fields by parsing `filters`:
- `season`
- `event_key`
- `event_name`
- `event_variant`
- `style_code`
- `style_name`
- `main_category`
- `category_key`
- `category_name`
- `master_category`
- `gender_key`
- `gender_name`
- `sector_key`
- `sector_name`

Silver should still derive raw-performance fields from raw headers via rename rules:
- `athlete_name`
- `performance_mark`
- `reaction_time`
- `wind`
- `birth_date`
- `country`
- `federation`
- `club`
- `championship`
- `position`
- `city`
- `event_date`

## Task 1: Lock The New Bronze/Silver Boundary In Tests

**Files:**
- Modify: `tests/test_rfea_ranking_flow.py`
- Modify: `tests/test_rfea_ranking_queries.py`
- Modify: `tests/test_rfea_ranking_connector.py`

- [ ] **Step 1: Write a failing silver test that uses only raw headers plus `filters`**

Add a bronze-row fixture shaped like this, with no top-level normalized filter columns:

```python
bronze_rows = [
    {
        "ATLETA": "MARIA PEREZ",
        "MARCA": "42:24.68",
        "CLUB": "Diputación Valencia C.A.",
        "F.N.": "29/04/1996",
        "PAÍS": "ESP",
        "FED.": "AND",
        "POS.": "1",
        "CIUDAD": "Tarragona",
        "FECHA": "02/08/2025",
        "athlete_id": "0017Q00000dKWMvQAO",
        "event_name": "",
        "source_url": "https://atletismorfea.es/ranking/atleta",
        "page_number": 1,
        "filters": json.dumps(
            {
                "season": "2025",
                "style": "AL",
                "style_label": "Pista",
                "category_key": "145",
                "category_label": "Absoluta",
                "master": "0",
                "gender": "2",
                "gender_label": "Femenino",
                "type": "11",
                "type_label": "Marcha",
                "event": "a1v7Q000000twnyQAA",
                "event_label": "10.000m marcha",
                "event_variant": "0",
                "foreign": "1",
            }
        ),
        "fetched_at": "2026-05-08T00:00:00",
        "scope_key": "abc",
        "row_hash": "def",
    }
]
```

Assert silver derives `season`, `style_code`, `style_name`, `category_key`, `gender_key`, `sector_key`, and `event_variant` from `filters`.

- [ ] **Step 2: Run the targeted flow test to verify it fails**

Run: `uv run pytest tests/test_rfea_ranking_flow.py -k filters_only_bronze -q`

Expected: FAIL because current silver expects top-level normalized bronze fields.

- [ ] **Step 3: Write a failing connector test for collision-free bronze rows**

Add a connector test that asserts normalized row payloads preserve raw `CLUB` but do not add a top-level `club` field:

```python
assert "CLUB" in row
assert "club" not in row
assert "filters" in row
```

- [ ] **Step 4: Run the targeted connector test to verify it fails**

Run: `uv run pytest tests/test_rfea_ranking_connector.py -k no_top_level_filter_columns -q`

Expected: FAIL because current bronze normalization still copies top-level filter fields.

- [ ] **Step 5: Write a failing test for state artifact paths**

Add a flow-path test asserting helper paths now resolve under `rfea_ranking_state`:

```python
assert _filters_by_season_path().endswith("rfea_ranking_state/filters_by_season/latest.json")
assert _filters_ingest_status_path().endswith("rfea_ranking_state/filters_ingest_status/latest.json")
assert _athlete_base_path().endswith("rfea_ranking_state/athlete_base/latest.json")
```

- [ ] **Step 6: Run the targeted path test to verify it fails**

Run: `uv run pytest tests/test_rfea_ranking_flow.py -k state_artifact_paths -q`

Expected: FAIL because current helper paths still point under `data/bronze/rfea_ranking/...`.

- [ ] **Step 7: Commit the failing-test checkpoint**

```bash
git add tests/test_rfea_ranking_connector.py tests/test_rfea_ranking_flow.py tests/test_rfea_ranking_queries.py
git commit -m "test(rfea-ranking): lock raw bronze contract"
```

## Task 2: Move Operational `latest.json` Artifacts Out Of The Bronze Entity Path

**Files:**
- Modify: `src/orchestration/flows/rfea_ranking/etl.py`
- Test: `tests/test_rfea_ranking_flow.py`

- [ ] **Step 1: Update the state helper functions**

Change the path helpers so all mutable state lives below `_state_dir()`:

```python
def _state_dir() -> str:
    return os.path.join(config.paths["bronze"], "rfea_ranking_state")


def _filters_by_season_path() -> str:
    return os.path.join(_state_dir(), "filters_by_season", "latest.json")


def _filters_ingest_status_path() -> str:
    return os.path.join(_state_dir(), "filters_ingest_status", "latest.json")


def _athlete_base_path() -> str:
    return os.path.join(_state_dir(), "athlete_base", "latest.json")
```

- [ ] **Step 2: Keep bronze row writes under the entity directory only**

Verify the chunk-writing code still writes only row payload files under `_bronze_entity_dir()` and does not save any `latest.json` state artifacts there.

- [ ] **Step 3: Run the path-focused flow tests**

Run: `uv run pytest tests/test_rfea_ranking_flow.py -k state_artifact_paths -q`

Expected: PASS.

- [ ] **Step 4: Commit the path-separation change**

```bash
git add src/orchestration/flows/rfea_ranking/etl.py tests/test_rfea_ranking_flow.py
git commit -m "refactor(rfea-ranking): separate crawl state artifacts"
```

## Task 3: Remove Top-Level Filter Duplication From Bronze Rows

**Files:**
- Modify: `src/connectors/sources/rfea_ranking.py`
- Test: `tests/test_rfea_ranking_connector.py`

- [ ] **Step 1: Remove top-level filter field copying in row normalization**

Update `_normalize_row_payload()` so it keeps:

```python
payload.update(
    {
        "source_url": source_url,
        "page_number": page_number,
        "filters": json.dumps(filters, ensure_ascii=False, sort_keys=True),
        "fetched_at": fetched_at,
        "scope_key": scope_key,
        "row_hash": row_hash,
    }
)
```

and does not copy `season`, `style`, `category_key`, `gender`, `type`, `event`, `fed`, `club`, `foreign`, `wind`, `circuito`, or `crono` into the top level.

- [ ] **Step 2: Keep raw source headers untouched**

Make sure `_extract_rows_from_html()` still preserves raw headers as-is:

```python
assert "ATLETA" in row
assert "CLUB" in row
assert "FED." in row
```

Do not rename or drop these in bronze.

- [ ] **Step 3: Keep only current-format enrichment fields**

Retain only the current row-level enrichment fields needed for downstream processing:
- `athlete_id`
- `event_name`

Do not add compatibility fields for removed formats such as a second copy of `athlete_name` at bronze time.

- [ ] **Step 4: Run connector regression tests**

Run: `uv run pytest tests/test_rfea_ranking_connector.py -q`

Expected: PASS, including the new collision-prevention test.

- [ ] **Step 5: Commit the bronze contract change**

```bash
git add src/connectors/sources/rfea_ranking.py tests/test_rfea_ranking_connector.py
git commit -m "refactor(rfea-ranking): keep bronze rows raw"
```

## Task 4: Parse `filters` In Silver And Remove Old Bronze Compatibility Logic

**Files:**
- Modify: `src/orchestration/flows/rfea_ranking/queries.py`
- Modify: `src/orchestration/flows/rfea_ranking/etl.py`
- Test: `tests/test_rfea_ranking_flow.py`
- Test: `tests/test_rfea_ranking_queries.py`

- [ ] **Step 1: Parse `filters` into a struct in silver**

Add a pre-derivation step in `etl.py` or `queries.py` that materializes parsed filters from the JSON string, for example:

```python
from pyspark.sql.types import StringType, StructField, StructType

FILTERS_SCHEMA = StructType(
    [
        StructField("season", StringType()),
        StructField("style", StringType()),
        StructField("style_label", StringType()),
        StructField("category_key", StringType()),
        StructField("category_label", StringType()),
        StructField("master", StringType()),
        StructField("gender", StringType()),
        StructField("gender_label", StringType()),
        StructField("type", StringType()),
        StructField("type_label", StringType()),
        StructField("event", StringType()),
        StructField("event_label", StringType()),
        StructField("event_variant", StringType()),
        StructField("foreign", StringType()),
        StructField("wind", StringType()),
        StructField("fed", StringType()),
        StructField("club", StringType()),
        StructField("circuito", StringType()),
        StructField("crono", StringType()),
    ]
)
```

and then:

```python
df = df.withColumn("filters_payload", sf.from_json("filters", FILTERS_SCHEMA))
```

- [ ] **Step 2: Derive silver dimension fields from `filters_payload`**

Update `RFEA_RANKING_STEPS["rfea_ranking"]["silver"]` so these derivations read from parsed filters:

```python
DerivedSpec("event_key", "filters_payload.event")
DerivedSpec("event_name", "coalesce(event_name, filters_payload.event_label)")
DerivedSpec("event_variant", "filters_payload.event_variant")
DerivedSpec("season", "filters_payload.season")
DerivedSpec("style_code", "filters_payload.style")
DerivedSpec("style_name", "filters_payload.style_label")
DerivedSpec("category_key", "filters_payload.category_key")
DerivedSpec("category_name", "filters_payload.category_label")
DerivedSpec("master_category", "filters_payload.master")
DerivedSpec("gender_key", "filters_payload.gender")
DerivedSpec("gender_name", "filters_payload.gender_label")
DerivedSpec("sector_key", "filters_payload.type")
DerivedSpec("sector_name", "filters_payload.type_label")
```

- [ ] **Step 3: Remove compatibility shims for deleted bronze formats**

Delete the logic that tries to support old bronze layouts, including:
- folding top-level `athlete_name` back into `ATLETA`
- optional backfill of top-level filter columns that no longer exist in the current contract

The flow should assume a fresh reingest with one supported bronze format.

- [ ] **Step 4: Keep athlete lookup and raw-column rename behavior minimal**

Preserve the current silver semantics:
- `RenameStep(RFEA_SOURCE_TO_ENGLISH)` still maps raw headers like `ATLETA` -> `athlete_name`
- `LookupStep` still attaches canonical `athlete_id`
- raw source athlete id still lands in `rfea_athlete_id`

- [ ] **Step 5: Run targeted silver tests**

Run: `uv run pytest tests/test_rfea_ranking_queries.py tests/test_rfea_ranking_flow.py -q`

Expected: PASS.

- [ ] **Step 6: Commit the silver parsing change**

```bash
git add src/orchestration/flows/rfea_ranking/etl.py src/orchestration/flows/rfea_ranking/queries.py tests/test_rfea_ranking_flow.py tests/test_rfea_ranking_queries.py
git commit -m "refactor(rfea-ranking): derive silver filters from json"
```

## Task 5: Verify End To End On A Fresh Reingest

**Files:**
- Modify if needed: `src/orchestration/ddl/tables.py`
- Test: existing targeted test files

- [ ] **Step 1: Re-run the targeted regression suite**

Run: `uv run pytest tests/test_rfea_ranking_connector.py tests/test_rfea_ranking_flow.py tests/test_rfea_ranking_queries.py -q`

Expected: PASS.

- [ ] **Step 2: Reingest bronze from scratch**

Run:

```bash
uv run python -m src.orchestration.flows rfea-ranking --layer bronze --mode season --season 2025
```

Expected: fresh bronze files written under `data/bronze/rfea_ranking/partition=<date>/...` and operational `latest.json` files written under `data/bronze/rfea_ranking_state/...`.

- [ ] **Step 3: Run silver on the fresh bronze ingest**

Run:

```bash
uv run python -m src.orchestration.flows rfea-ranking --layer silver
```

Expected: PASS without `[COLUMN_ALREADY_EXISTS]` on `club`.

- [ ] **Step 4: Inspect one bronze row and one silver row**

Check that bronze has:
- raw `CLUB`
- raw `ATLETA`
- `filters`
- no top-level `club`

Check that silver has:
- normalized `club`
- derived `season`
- derived `style_code`
- derived `event_variant`

- [ ] **Step 5: Commit any final verification-driven fixes**

```bash
git add src/connectors/sources/rfea_ranking.py src/orchestration/flows/rfea_ranking/etl.py src/orchestration/flows/rfea_ranking/queries.py tests/test_rfea_ranking_connector.py tests/test_rfea_ranking_flow.py tests/test_rfea_ranking_queries.py
git commit -m "fix(rfea-ranking): finalize raw bronze filter parsing"
```

## Self-Review Notes

- This plan intentionally removes backward-compat support for deleted bronze layouts.
- This plan intentionally keeps bronze as one current contract and pushes filter normalization to silver.
- This plan intentionally separates mutable crawler state from raw bronze row storage.
- No DDL change is expected unless implementation discovers the current silver table is missing already-selected columns.

Plan complete and saved to `docs/superpowers/plans/2026-05-07-rfea-ranking-raw-bronze-silver-derivations.md`. Two execution options:

**1. Subagent-Driven (recommended)** - I dispatch a fresh subagent per task, review between tasks, fast iteration

**2. Inline Execution** - Execute tasks in this session using executing-plans, batch execution with checkpoints

**Which approach?**

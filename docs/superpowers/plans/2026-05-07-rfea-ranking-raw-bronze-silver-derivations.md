# RFEA Ranking Raw Bronze + Silver Derivations Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Keep bronze lossless for ranking rows while making silver derive as many source-backed dimensions as possible, including event name, season, category, gender, sector, and top mode (`short track | pista | ruta | marcha`).

**Architecture:** Bronze should stop translating or dropping ranking table columns and should preserve raw source context needed for later derivation. Discovery should capture the source filter dimensions explicitly, especially `style` (`PC|AL|RT|MA`) and `gender` (`1|2`), plus human-readable labels from the options endpoint. Silver should become the semantic layer that derives normalized analytics fields from those raw bronze columns and raw scope metadata.

**Tech Stack:** Python, requests, lxml, PySpark, existing ETL step library, Delta Lake, pytest.

---

## Key Findings To Preserve During Implementation

- The top four UI tabs are a raw source field named `style`, not the later URL slot currently called `short`.
- The raw style values from the live HTML form are:
  - `PC` = Short track / Pista cubierta
  - `AL` = Pista / Aire libre
  - `RT` = Ruta
  - `MA` = Marcha
- The existing options endpoint already takes `style` and `gender` as path parameters:
  - `/options/ranking/{season}/{style}/{category}/{master}/{gender}/{type}`
- The current connector hardcodes `AL` and `2` in options discovery, so current scope discovery is biased to one top mode and one sex.
- The discovery fix is not just "make these parameters configurable". It must actively enumerate the full source-backed discovery space for `style` and `gender` unless the run is intentionally scoped narrower.
- The current ranking URL slot named `short` in the connector is not the top category. From live source evidence it matches the event suffix in values like `a1v...::0` and `a1v...::1`.
- In the live source examined so far, the event suffix alternatives are only:
  - `0` = default event variant
  - `1` = ST event variant
- Bronze currently drops `ATLETA` and any non-whitelisted columns because `_extract_rows_from_html()` filters headers through `SOURCE_TO_CANONICAL_FIELDS`.

## File Map

**Modify:**
- `src/connectors/sources/rfea_ranking.py`
- `src/orchestration/flows/rfea_ranking/queries.py`
- `src/orchestration/flows/rfea_ranking/etl.py`
- `src/orchestration/ddl/tables.py`
- `tests/test_rfea_ranking_connector.py`
- `tests/test_rfea_ranking_flow.py`
- `tests/test_rfea_ranking_queries.py`

**Possible modify if needed for DDL evolution tracking:**
- `src/orchestration/ddl/evolution.py`

## Target Bronze Contract

Bronze should keep:
- all ranking table headers exactly as delivered (`ATLETA`, `MARCA`, `VIENTO`, `CLUB`, `F.N.`, `PAÍS`, `FED.`, `POS.`, `CIUDAD`, `FECHA`, plus any future headers)
- current operational metadata (`source_url`, `page_number`, `fetched_at`, `scope_key`, `row_hash`)
- raw scope metadata copied from source discovery / request context, not inferred metrics:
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
  - `wind`
  - `foreign`
  - `fed`
  - `club`
  - `circuito`
  - `crono`
- keep `filters` if it is still useful operationally, but treat the explicit raw columns above as the stable bronze contract for silver derivation.

## Target Silver Contract

Silver should derive at least:
- `athlete_name` from `ATLETA`
- `event_name` from bronze `event_label`
- `season` from bronze `season`
- `category_key` and `category_name`
- `master_category` from bronze `master`
- `gender_key` and `gender_name`
- `sector_key` and `sector_name`
- `style_code` and `style_name`
- `main_category` normalized to one of:
  - `short_track`
  - `pista`
  - `ruta`
  - `marcha`
- `event_variant` from the source suffix currently seen as `0|1`
- existing performance columns already projected for ranking analytics

### Task 1: Lock Regression Coverage For Raw Bronze Extraction

**Files:**
- Modify: `tests/test_rfea_ranking_connector.py`

- [ ] **Step 1: Write a failing test for preserving non-whitelisted table headers**

Add a test that feeds `_extract_rows_from_html()` a ranking table containing `ATLETA`, `MARCA`, and one unexpected header like `RANK`, then assert all three are preserved in the extracted row dictionary.

- [ ] **Step 2: Run the targeted test to verify it fails**

Run: `uv run pytest tests/test_rfea_ranking_connector.py -k preserve_non_whitelisted_headers -q`

Expected: FAIL because `_extract_rows_from_html()` still filters through `SOURCE_TO_CANONICAL_FIELDS`.

- [ ] **Step 3: Write a failing test for raw scope metadata on discovered scopes**

Add a test around `_discover_filter_combinations()` asserting each returned scope includes raw source dimensions and labels:
- `style`
- `style_label`
- `gender`
- `gender_label`
- `event`
- `event_label`
- `event_variant`
- `type`
- `type_label`
- `category_key`
- `category_label`

Use a small fake options payload so the test is deterministic.

- [ ] **Step 4: Run the targeted test to verify it fails**

Run: `uv run pytest tests/test_rfea_ranking_connector.py -k raw_scope_metadata -q`

Expected: FAIL because the current connector only returns ids/flags and does not preserve labels or `style`/`gender` dynamically.

- [ ] **Step 5: Write a failing test for the meaning of the current `short` slot**

Add a test proving the event suffix is preserved as a raw bronze field such as `event_variant`, with live-style event values like `a1v7Q000000twiaQAA::1`.

- [ ] **Step 6: Run the targeted test to verify it fails**

Run: `uv run pytest tests/test_rfea_ranking_connector.py -k event_variant -q`

Expected: FAIL because the connector currently collapses this into `short` without an explicit semantic field.

### Task 2: Make Scope Discovery Source-Faithful

**Files:**
- Modify: `src/connectors/sources/rfea_ranking.py`
- Test: `tests/test_rfea_ranking_connector.py`

- [ ] **Step 1: Replace hardcoded discovery parameters with explicit raw dimensions**

In `rfea_ranking.py`, refactor options discovery so `_discover_filter_combinations()` accepts and carries raw `style`, `gender`, `category`, and `master` inputs instead of hardcoding `AL`, `145`, `0`, and `2` into the endpoint path.

Implementation notes:
- `style` must support `PC|AL|RT|MA`
- `gender` must support `1|2`
- preserve category and master from current behavior unless the current run widens them deliberately

- [ ] **Step 2: Make discovery iterate the full source-backed style/gender space**

Update discovery so a normal ranking discovery run enumerates:
- `style in {PC, AL, RT, MA}`
- `gender in {1, 2}`

For each selected season/category/master combination, call the corresponding source endpoint:
- `/options/ranking/{season}/{style}/{category}/{master}/{gender}/{type}`

Implementation notes:
- start with `type=0` or the source equivalent needed to obtain event/type options, then expand downstream as the connector already does
- if the flow later adds CLI narrowing for `style` or `gender`, that narrowing should reduce this cartesian space intentionally rather than relying on hidden hardcoded defaults
- cached `filters_by_season` entries must remain unambiguous across `style` and `gender`, so two scopes that differ only by one of those dimensions never collapse together

- [ ] **Step 3: Preserve source labels when constructing scopes**

When iterating through options payloads, store both keys and labels in the scope dictionary.

Minimum raw scope fields to add:
- `style`
- `style_label`
- `gender`
- `gender_label`
- `category_key`
- `category_label`
- `type`
- `type_label`
- `event`
- `event_label`
- `event_variant`

Implementation notes:
- derive `event_variant` by splitting `event` option values on `::`
- do not rename these to analytics names yet

- [ ] **Step 4: Keep the current request URL working while clarifying naming**

Refactor the current field named `short` in ranking scopes so the code reflects its actual meaning.

Recommended minimal change:
- keep the URL builder compatible
- introduce `event_variant` as the semantic raw field
- set the URL segment from `event_variant`
- stop treating that field as the top style category

- [ ] **Step 5: Add a regression test for style/gender discovery coverage**

Add a connector test that stubs options discovery and asserts a normal discovery pass attempts all required top-mode and sex combinations rather than only `AL` and `2`.

Minimum assertions:
- at least one request is made for each `style` in `PC|AL|RT|MA`
- requests cover both `gender=1` and `gender=2`
- discovered scopes retain those values in their emitted scope dictionaries

- [ ] **Step 6: Run connector tests**

Run: `uv run pytest tests/test_rfea_ranking_connector.py -q`

Expected: PASS for new and existing connector tests.

### Task 3: Make Bronze Lossless

**Files:**
- Modify: `src/connectors/sources/rfea_ranking.py`
- Test: `tests/test_rfea_ranking_connector.py`

- [ ] **Step 1: Remove the bronze header whitelist**

Update `_extract_rows_from_html()` so it no longer skips headers not present in `SOURCE_TO_CANONICAL_FIELDS`.

Implementation notes:
- normalize header text as today
- if a header exists, keep it
- ignore only empty/unrecoverable headers

- [ ] **Step 2: Keep athlete id extraction unchanged**

Preserve the anchor-based `athlete_id` extraction so bronze remains fast and does not depend on athlete-detail fetches.

- [ ] **Step 3: Attach raw scope metadata into each normalized bronze row**

In `_normalize_row_payload()`, copy the raw scope fields from `filters` into the output row as first-class bronze columns.

Minimum fields to copy:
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

- [ ] **Step 4: Keep `filters` only as an operational blob**

Do not rely on JSON parsing of `filters` inside silver for the new dimensions when first-class raw bronze columns are available.

- [ ] **Step 5: Run the focused connector tests again**

Run: `uv run pytest tests/test_rfea_ranking_connector.py -k "preserve_non_whitelisted_headers or raw_scope_metadata or event_variant or ranking_mode_builds_rows" -q`

Expected: PASS.

### Task 4: Redesign Silver Around Source-Backed Derivations

**Files:**
- Modify: `src/orchestration/flows/rfea_ranking/queries.py`
- Modify: `src/orchestration/flows/rfea_ranking/etl.py`
- Modify: `tests/test_rfea_ranking_queries.py`
- Modify: `tests/test_rfea_ranking_flow.py`

- [ ] **Step 1: Write a failing silver test for the new dimensions**

Add a test that feeds a bronze-like Spark DataFrame containing:
- `ATLETA`
- `MARCA`
- `season`
- `style`
- `style_label`
- `category_key`
- `category_label`
- `gender`
- `gender_label`
- `type`
- `type_label`
- `event_label`
- `event_variant`

Assert silver outputs at least:
- `athlete_name`
- `event_name`
- `season`
- `category_name`
- `gender_name`
- `sector_name`
- `style_name`
- `main_category`

- [ ] **Step 2: Run the targeted silver test to verify it fails**

Run: `uv run pytest tests/test_rfea_ranking_flow.py -k silver_derives_source_backed_dimensions -q`

Expected: FAIL because current silver does not project these fields.

- [ ] **Step 3: Expand `RFEA_SOURCE_TO_ENGLISH` only for true column renames**

In `queries.py`, keep raw Spanish table columns as the rename source for business fields, for example:
- `ATLETA` -> `athlete_name`
- `MARCA` -> `performance_mark`
- `VIENTO` -> `wind`
- `F.N.` -> `birth_date`

Do not use this map for non-table scope metadata.

- [ ] **Step 4: Project raw scope metadata directly in silver**

Extend the silver `SelectStep` pipeline so it carries and/or renames bronze raw scope fields into silver analytics fields.

Recommended silver output fields:
- `athlete_id`
- `athlete_name`
- `event_key`
- `event_name`
- `event_variant`
- `season`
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
- `source_url`
- `page_number`
- `scope_key`
- `fetched_at`
- `row_hash`

- [ ] **Step 5: Derive `main_category` from raw `style` only**

Implement `main_category` in silver from bronze `style` with a deterministic mapping:
- `PC` -> `short_track`
- `AL` -> `pista`
- `RT` -> `ruta`
- `MA` -> `marcha`

Do not derive this heuristically from titles if `style` is available from source.

- [ ] **Step 6: Keep optional-source handling minimal**

If some older bronze files lack the new raw scope columns, backfill them as nullable only where necessary to keep silver stable during transition. Do not block the new design on backfilling historical bronze unless needed operationally.

- [ ] **Step 7: Run silver and query tests**

Run: `uv run pytest tests/test_rfea_ranking_flow.py tests/test_rfea_ranking_queries.py -q`

Expected: PASS.

### Task 5: Align DDL With The New Silver Schema

**Files:**
- Modify: `src/orchestration/ddl/tables.py`
- Possible modify: `src/orchestration/ddl/evolution.py`
- Test: `tests/test_ddl_tables.py`

- [ ] **Step 1: Update `silver.rfea_ranking` DDL**

Add the new source-backed analytic columns introduced in Task 4.

Minimum expected additions:
- `athlete_id`
- `event_key`
- `season`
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
- `event_variant`

- [ ] **Step 2: Add an evolution entry if the project requires schema evolution for existing tables**

If `silver.rfea_ranking` already exists in the local warehouse contract, add the necessary `ALTER TABLE` statements in `evolution.py` rather than assuming a reset.

- [ ] **Step 3: Run DDL tests**

Run: `uv run pytest tests/test_ddl_tables.py -q`

Expected: PASS.

### Task 6: End-to-End Verification

**Files:**
- Modify only if verification exposes gaps

- [ ] **Step 1: Run the full ranking test slice**

Run: `uv run pytest tests/test_rfea_ranking_connector.py tests/test_rfea_ranking_flow.py tests/test_rfea_ranking_queries.py tests/test_ddl_tables.py -q`

Expected: PASS.

- [ ] **Step 2: Run bronze ingestion smoke check**

Run: `uv run python -m src.orchestration.flows rfea-ranking --layer bronze --mode season --seasons 2025 --max-pages 1`

Expected:
- bronze files written
- rows contain raw table columns like `ATLETA`
- rows contain raw scope columns like `style`, `style_label`, `gender`, `gender_label`, `event_label`

- [ ] **Step 3: Run silver smoke check**

Run: `uv run python -m src.orchestration.flows rfea-ranking --layer silver`

Expected:
- `silver.rfea_ranking` writes successfully
- derived dimensions are populated from bronze source context

- [ ] **Step 4: Inspect one written bronze file and one silver row**

Verify manually with the smallest available read path that:
- bronze contains `ATLETA` and raw style/gender/category/event fields
- silver contains `athlete_name`, `event_name`, `season`, `category_name`, `gender_name`, `style_name`, and `main_category`

### Task 7: Cleanup And Handoff

**Files:**
- Modify plan file only if reality diverges during implementation

- [ ] **Step 1: Remove dead naming tied to the old canonical bronze assumption**

If `SOURCE_TO_CANONICAL_FIELDS` still exists only for silver naming, move or rename it so the connector no longer implies bronze canonicalization.

- [ ] **Step 2: Summarize the final source model in code comments where it matters**

Add one short comment near scope discovery or URL building clarifying:
- `style` is the top mode (`PC|AL|RT|MA`)
- `event_variant` is the event suffix currently observed as `0|1`

- [ ] **Step 3: Re-run the full verification commands**

Run:
- `uv run pytest tests/test_rfea_ranking_connector.py tests/test_rfea_ranking_flow.py tests/test_rfea_ranking_queries.py tests/test_ddl_tables.py -q`
- `uv run python -m src.orchestration.flows rfea-ranking --layer bronze --mode season --seasons 2025 --max-pages 1`
- `uv run python -m src.orchestration.flows rfea-ranking --layer silver`

Expected: all commands succeed.

## Recommended Execution Notes

- Best boundary: raw bronze + source-backed silver derivation.
- Do not add inferred metrics to bronze unless they come directly from a source field or source label.
- Prefer `style` over title parsing for the top mode because `style` is directly present in the source form and options endpoint.
- Use title parsing only as a fallback or verification mechanism, not as the primary source for `main_category`.
- Preserve first-class raw scope columns in bronze so silver does not need to parse the `filters` JSON blob for routine dimensions.

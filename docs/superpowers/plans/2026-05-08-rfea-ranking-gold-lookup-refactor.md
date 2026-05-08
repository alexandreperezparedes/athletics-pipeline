# RFEA Ranking Gold Lookup Refactor Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Move canonical athlete resolution for RFEA ranking from silver to gold.

**Architecture:** Keep `silver.rfea_ranking` as source-normalized RFEA data with `rfea_athlete_id` only. Apply `LookupStep` against `silver.athletes` in the gold layer, then project canonical `athlete_id` into `gold.rfea_ranking`. With lookup in gold, the `athletes` cascade can refresh RFEA with a gold-only rerun like sprint trials and ADR.

**Tech Stack:** Python, PySpark, Delta Lake, pytest.

---

### Task 1: Move The RFEA Lookup Boundary

**Files:**
- Modify: `tests/test_rfea_ranking_queries.py`
- Modify: `tests/test_rfea_ranking_flow.py`
- Modify: `src/orchestration/flows/rfea_ranking/queries.py`
- Modify: `src/orchestration/ddl/tables.py`

- [ ] **Step 1: Write failing query tests**

Assert that silver has no `LookupStep`, silver DDL has no canonical `athlete_id`, and gold contains a `LookupStep` attaching `athlete_id` from `silver.athletes`.

- [ ] **Step 2: Write failing flow tests**

Assert that silver output excludes canonical `athlete_id`, while gold attaches matched IDs and keeps unmatched IDs as `NULL`.

- [ ] **Step 3: Move production lookup**

Remove the silver `LookupStep` and silver `athlete_id` projection. Add the same `LookupStep` before the gold `SelectStep`.

- [ ] **Step 4: Update DDL**

Remove `athlete_id INT` from `silver.rfea_ranking`. Keep `athlete_id INT` in `gold.rfea_ranking`.

### Task 2: Align Athlete Cascade

**Files:**
- Modify: `tests/test_athletes_flow.py`
- Modify: `src/orchestration/flows/athletes/etl.py`

- [ ] **Step 1: Write failing cascade test**

Assert that `AthletesFlow._rfea_ranking_factory` is registered with `layers_to_run=["gold"]`.

- [ ] **Step 2: Update dependant wiring**

Change the RFEA dependant from `layers_to_run=["silver", "gold"]` to `layers_to_run=["gold"]`.

### Task 3: Verify

**Files:**
- Test: `tests/test_rfea_ranking_queries.py`
- Test: `tests/test_rfea_ranking_flow.py`
- Test: `tests/test_athletes_flow.py`

- [ ] **Step 1: Run query tests**

Run: `uv run pytest tests/test_rfea_ranking_queries.py -q`
Expected: PASS.

- [ ] **Step 2: Run focused flow tests**

Run: `uv run pytest tests/test_rfea_ranking_flow.py -k "silver_handles_bronze_rows_without_optional_columns or gold_keeps_canonical_athlete_id_and_nulls or silver_derives_dimensions_from_filters_only_bronze_rows or silver_keeps_rows_without_canonical_athlete_lookup" -q`
Expected: PASS.

- [ ] **Step 3: Run focused cascade tests**

Run: `uv run pytest tests/test_athletes_flow.py -k "rfea_ranking_gold_cascade or athletes_silver_cascades_to_dependants" -q`
Expected: PASS.

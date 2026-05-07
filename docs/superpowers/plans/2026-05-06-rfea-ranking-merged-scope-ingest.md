# RFEA Ranking Scope-Ingest Refactor Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Remove duplicated ranking-page requests by merging scope validation and row ingestion into one pass, while persisting season filters and per-scope ingest state for exact resume.

**Architecture:** Keep season filter discovery as a separate cached stage, but replace the current "discover scopes then fetch scopes again" flow with a single scope-ingest loop. Each filter combination becomes one persisted scope state machine keyed by `scope_key`, and successful page fetches are written immediately so recovery resumes at `last_page_succeeded + 1`.

**Tech Stack:** Python, requests, loguru, current bronze JSON sink/checkpoint flow, pytest, monkeypatch-based connector tests

---

### Task 1: Lock Down Current Behavior With Failing Tests

**Files:**
- Modify: `src/connectors/sources/rfea_ranking.py`
- Test: `tests/test_rfea_ranking_connector.py`

- [ ] Add tests for current-season filter reuse override (`reuse_current_season_filters=True`) with zero discovery calls when cache exists.
- [ ] Add test proving ranking requests are not duplicated between discovery and ingest phases.
- [ ] Add resume test: if `last_page_succeeded=7`, next run starts at page `8`.
- [ ] Add state transition tests for `invalid` (first page empty) and `completed` (later pagination end).
- [ ] Run: `uv run pytest tests/test_rfea_ranking_connector.py -q` and confirm RED before implementation.

### Task 2: Add Season Filter Cache Resolution

**Files:**
- Modify: `src/connectors/sources/rfea_ranking.py`
- Test: `tests/test_rfea_ranking_connector.py`

- [ ] Implement `_resolve_filters_by_season(...)` with policy:
  - past seasons: reuse cache if present
  - current season: refresh by default
  - current season override: reuse cache when `reuse_filters=True`
- [ ] Keep autocomplete mode isolated from ranking filter cache logic.
- [ ] Expose cache via connector getter for flow persistence.
- [ ] Run targeted connector tests and verify GREEN.

### Task 3: Replace Scope Discovery With Single-Pass Scope Ingest

**Files:**
- Modify: `src/connectors/sources/rfea_ranking.py`
- Test: `tests/test_rfea_ranking_connector.py`

- [ ] Remove duplicated ranking endpoint traversal (`_discover_ranking_scopes` no longer used in ranking mode ingest path).
- [ ] Iterate season filter combinations directly as scope requests.
- [ ] Add `_scope_ingest_status` state store keyed by `scope_key`.
- [ ] Persist/transition statuses: `not_checked`, `in_progress`, `valid`, `invalid`, `blocked`, `failed`, `completed`.
- [ ] Update state before and after each page attempt.
- [ ] Extract and normalize rows immediately on successful page responses.
- [ ] Resume each scope at `last_page_succeeded + 1`.
- [ ] Run targeted tests for no-duplication and resume behavior.

### Task 4: Fix Ban Tracking To Use Scope Identity

**Files:**
- Modify: `src/connectors/sources/rfea_ranking.py`
- Test: `tests/test_rfea_ranking_connector.py`

- [ ] Ensure `_target_from_context` uses `scope_key` for ranking scope page blocking identity.
- [ ] Ensure page number changes do not count as distinct blocked targets for the same scope.
- [ ] Keep ban streak reset only on successful `2xx` responses.
- [ ] Run targeted test for one-scope/multi-page 403 behavior.

### Task 5: Persist Filter Cache And Scope Status In Flow

**Files:**
- Modify: `src/orchestration/flows/rfea_ranking/etl.py`
- Modify: `src/connectors/sources/rfea_ranking.py`
- Test: `tests/test_rfea_ranking_flow.py`

- [ ] Add artifact paths:
  - `data/bronze/rfea_ranking/filters_by_season/latest.json`
  - `data/bronze/rfea_ranking/filters_ingest_status/latest.json`
- [ ] Load artifacts before connector run and pass into connector.
- [ ] Persist artifacts after run (including blocked/failure exits).
- [ ] Add tests proving persistence and reuse behavior.

### Task 6: Add Incremental Flush During Long Runs

**Files:**
- Modify: `src/orchestration/flows/rfea_ranking/etl.py`
- Modify: `src/connectors/sources/rfea_ranking.py`
- Test: `tests/test_rfea_ranking_flow.py`

- [ ] Add page-success callback from connector to flow.
- [ ] Flush newly extracted rows and latest state artifacts incrementally per successful page.
- [ ] Avoid duplicate final writes when rows already flushed.
- [ ] Add tests proving mid-run state durability.

### Task 7: Add CLI + Config Control For Filter Reuse

**Files:**
- Modify: `src/orchestration/flows/rfea_ranking/etl.py`
- Modify: `configs/config.yaml` (optional default)
- Test: `tests/test_rfea_ranking_flow.py`

- [ ] Add CLI flag `--reuse-filters`.
- [ ] Add config default key (e.g., `rfea_ranking.reuse_filters`) and CLI override precedence.
- [ ] Pass effective option into connector.
- [ ] Add tests for CLI-overrides-config behavior.

### Task 8: Build Athlete Base From Ranking Output

**Files:**
- Modify: `src/orchestration/flows/rfea_ranking/etl.py`
- Test: `tests/test_rfea_ranking_flow.py`

- [ ] Create deduplicated athlete base from ingested ranking rows.
- [ ] Persist artifact at `data/bronze/rfea_ranking/athlete_base/latest.json`.
- [ ] Add tests for dedup correctness.

### Task 9: Full Verification

**Files:**
- Test: `tests/test_rfea_ranking_connector.py`
- Test: `tests/test_rfea_ranking_flow.py`

- [ ] Run: `uv run pytest tests/test_rfea_ranking_connector.py tests/test_rfea_ranking_flow.py -q`.
- [ ] Smoke (past season, reuse expected):
  - `uv run python -m src.orchestration.flows rfea-ranking --layer bronze --mode season --season 2025 --max-pages-per-scope 1 --max-pages 1`
- [ ] Smoke (current season, refresh default):
  - `uv run python -m src.orchestration.flows rfea-ranking --layer bronze --mode season --season 2026 --max-pages-per-scope 1 --max-pages 1`
- [ ] Smoke (current season, explicit reuse):
  - `uv run python -m src.orchestration.flows rfea-ranking --layer bronze --mode season --season 2026 --reuse-filters --max-pages-per-scope 1 --max-pages 1`

---

## Acceptance Criteria

- No duplicated ranking-page requests between validation and ingestion paths in ranking mode.
- Scope-level resume starts from `last_page_succeeded + 1`.
- `filters_by_season` persists and obeys policy: past seasons reuse; current season refresh default; optional reuse via CLI/config.
- `filters_ingest_status` persists with durable state transitions and survives interruptions.
- Blocking logic uses scope identity rather than page URL identity.
- Incremental writes preserve progress without waiting for full run completion.

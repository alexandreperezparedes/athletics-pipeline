# RFEA Ranking Scraper Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a new `rfea-ranking` medallion flow that scrapes `https://atletismorfea.es/ranking/atleta` with Scrapling, supports full/season/delta modes, stores canonical English fields, and tracks incremental crawl state in warehouse table `silver.rfea_ranking_state`.

**Architecture:** Add one new source connector for extraction and discovery (`RfeaRankingConnector`) and one new flow (`RfeaRankingFlow`) with bronze/silver/gold stages. Bronze writes raw snapshots plus parsed rows, silver normalizes and deduplicates using `RenameStep` and `CastStep`, and gold publishes curated analytics rows. Incremental behavior is controlled by flow mode and persisted in `silver.rfea_ranking_state`.

**Tech Stack:** Python 3.9, PySpark 3.5.x, Delta Lake, existing `BaseFlow` and ETL `Step` library, `requests`, Scrapling.

---

### Task 1: Add dependency and connector exports

**Files:**
- Modify: `pyproject.toml`
- Modify: `src/connectors/sources/__init__.py`
- Modify: `src/connectors/__init__.py`
- Test: `tests/test_connectors.py`

- [ ] **Step 1: Write the failing test for connector export**

```python
def test_rfea_ranking_connector_is_exported():
    from src.connectors.sources import RfeaRankingConnector
    assert RfeaRankingConnector is not None
```

- [ ] **Step 2: Run test to verify it fails**

Run: `uv run pytest tests/test_connectors.py::test_rfea_ranking_connector_is_exported -v`  
Expected: FAIL with `ImportError` or missing symbol.

- [ ] **Step 3: Add Scrapling dependency**

Add to `pyproject.toml`:

```toml
dependencies = [
    # ...
    "scrapling>=0.2.0",
]
```

- [ ] **Step 4: Export connector symbol placeholders**

Add import/export entries in:
- `src/connectors/sources/__init__.py`
- `src/connectors/__init__.py`

```python
from .rfea_ranking import RfeaRankingConnector
```

- [ ] **Step 5: Re-run test**

Run: `uv run pytest tests/test_connectors.py::test_rfea_ranking_connector_is_exported -v`  
Expected: PASS, or fail next on missing connector file until Task 2.

### Task 2: Implement `RfeaRankingConnector` (fetch, discover, parse)

**Files:**
- Create: `src/connectors/sources/rfea_ranking.py`
- Test: `tests/test_rfea_ranking_connector.py`

- [ ] **Step 1: Write failing tests for connector contract and mapping**

```python
from src.connectors.sources.rfea_ranking import (
    RfeaRankingConnector,
    SOURCE_TO_CANONICAL_FIELDS,
)


def test_source_field_mapping_is_complete():
    expected = {
        "MARCA": "performance_mark",
        "ST": "reaction_time",
        "VIENTO": "wind",
        "F.N.": "birth_date",
        "PAÍS": "country",
        "FED.": "federation",
        "CLUB": "club",
        "CAMPEONATO": "championship",
        "POS.": "position",
        "CIUDAD": "city",
        "FECHA": "event_date",
    }
    assert SOURCE_TO_CANONICAL_FIELDS == expected


def test_scope_key_is_deterministic():
    connector = RfeaRankingConnector()
    a = connector.build_scope_key({"season": "2025", "event": "100m"})
    b = connector.build_scope_key({"event": "100m", "season": "2025"})
    assert a == b
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `uv run pytest tests/test_rfea_ranking_connector.py -v`  
Expected: FAIL with module not found.

- [ ] **Step 3: Implement connector skeleton**

Create `src/connectors/sources/rfea_ranking.py` with:
- `class RfeaRankingConnector(SourceConnector)`
- `BASE_URL = "https://atletismorfea.es/ranking/atleta"`
- `SOURCE_TO_CANONICAL_FIELDS` dict
- `build_scope_key(filters: dict[str, str]) -> str`
- `run(source: str = BASE_URL, **kwargs) -> list[dict]`

- [ ] **Step 4: Implement extraction pipeline methods**

Include methods:
- `_discover_filter_space(...)`
- `_build_scope_requests(...)`
- `_fetch_scope_page(...)`
- `_extract_rows_from_response(...)`
- `_normalize_row_payload(...)`

Returned row payload must include:
- `athlete_name`, `event_name`
- source fields as landed (Spanish labels preserved in raw payload)
- crawl metadata: `source_url`, `page_number`, `filters`, `fetched_at`, `scope_key`, `row_hash`

- [ ] **Step 5: Add adapter fallback logic**

Extraction preference:
1. XHR/API adapter (if discoverable)
2. HTML adapter with Scrapling

- [ ] **Step 6: Re-run tests**

Run: `uv run pytest tests/test_rfea_ranking_connector.py -v`  
Expected: PASS.

### Task 3: Add flow query steps with `RenameStep` mapping

**Files:**
- Create: `src/orchestration/flows/rfea_ranking/queries.py`
- Test: `tests/test_rfea_ranking_queries.py`

- [ ] **Step 1: Write failing query-step tests**

```python
from src.orchestration.flows.rfea_ranking.queries import RFEA_RANKING_STEPS
from src.etl.steps import RenameStep


def test_silver_starts_with_rename_step():
    silver = RFEA_RANKING_STEPS["rfea_ranking"]["silver"]
    assert isinstance(silver[0], RenameStep)
```

- [ ] **Step 2: Run test to verify it fails**

Run: `uv run pytest tests/test_rfea_ranking_queries.py -v`  
Expected: FAIL with module not found.

- [ ] **Step 3: Implement silver/gold steps**

Create `src/orchestration/flows/rfea_ranking/queries.py`:
- `RFEA_SOURCE_TO_ENGLISH = {...}`
- `RFEA_RANKING_STEPS = {"rfea_ranking": {"silver": [...], "gold": [...]}}`

Silver must include:
- `RenameStep(RFEA_SOURCE_TO_ENGLISH)`
- `CastStep(...)` for typed fields (`position`, `event_date`, `birth_date`)
- `SelectStep(...)` canonical fields + metadata

Gold must include:
- `SelectStep(...)` curated fields for consumption/export

- [ ] **Step 4: Re-run tests**

Run: `uv run pytest tests/test_rfea_ranking_queries.py -v`  
Expected: PASS.

### Task 4: Implement `RfeaRankingFlow` and CLI integration

**Files:**
- Create: `src/orchestration/flows/rfea_ranking/__init__.py`
- Create: `src/orchestration/flows/rfea_ranking/etl.py`
- Modify: `src/orchestration/flows/__init__.py`
- Test: `tests/test_rfea_ranking_flow.py`

- [ ] **Step 1: Write failing flow registration test**

```python
def test_rfea_flow_registered_in_cli_registry():
    from src.orchestration.flows import _REGISTRY
    names = [flow.name for flow in _REGISTRY]
    assert "rfea_ranking" in names
```

- [ ] **Step 2: Run test to verify it fails**

Run: `uv run pytest tests/test_rfea_ranking_flow.py::test_rfea_flow_registered_in_cli_registry -v`  
Expected: FAIL.

- [ ] **Step 3: Implement flow class**

In `src/orchestration/flows/rfea_ranking/etl.py`:
- `class RfeaRankingFlow(BaseFlow): name = "rfea_ranking"`
- CLI args:
  - `--mode` choices `full|season|delta`
  - `--season` comma-separated list
  - `--layer`
  - `--export`

Bronze:
- call `RfeaRankingConnector().run(...)`
- write raw and parsed payloads with `JSONSink`

Silver:
- read bronze with `JsonConnector`
- apply `RFEA_RANKING_STEPS["rfea_ranking"]["silver"]`
- dedup by `row_hash`
- add `_updated_at`
- write `silver.rfea_ranking`

Gold:
- apply gold steps
- write `gold.rfea_ranking`

- [ ] **Step 4: Register flow in CLI**

Update `src/orchestration/flows/__init__.py`:
- import `RfeaRankingFlow`
- append `RfeaRankingFlow()` to `_REGISTRY`

- [ ] **Step 5: Add flow package export**

Create `src/orchestration/flows/rfea_ranking/__init__.py` exporting `RfeaRankingFlow`.

- [ ] **Step 6: Re-run flow tests**

Run: `uv run pytest tests/test_rfea_ranking_flow.py -v`  
Expected: PASS.

### Task 5: Add warehouse DDL for data and state tables

**Files:**
- Modify: `src/orchestration/ddl/tables.py`
- Modify: `src/orchestration/ddl/evolution.py` (only if explicit manual changes are required)
- Test: `tests/test_ddl_tables.py`

- [ ] **Step 1: Write failing DDL presence test**

```python
from src.orchestration.ddl.tables import SILVER_TABLES, GOLD_TABLES


def test_rfea_tables_declared():
    assert "silver.rfea_ranking" in SILVER_TABLES
    assert "silver.rfea_ranking_state" in SILVER_TABLES
    assert "gold.rfea_ranking" in GOLD_TABLES
```

- [ ] **Step 2: Run test to verify it fails**

Run: `uv run pytest tests/test_ddl_tables.py::test_rfea_tables_declared -v`  
Expected: FAIL.

- [ ] **Step 3: Add table contracts**

In `src/orchestration/ddl/tables.py` add:
- `silver.rfea_ranking`
- `silver.rfea_ranking_state`
- `gold.rfea_ranking`

State table columns:
- `scope_key`, `last_page`, `last_seen_hash`, `last_crawled_at`, `status`, `error_count`, `_updated_at`

- [ ] **Step 4: Re-run DDL test**

Run: `uv run pytest tests/test_ddl_tables.py::test_rfea_tables_declared -v`  
Expected: PASS.

### Task 6: Implement incremental state read/write behavior

**Files:**
- Modify: `src/orchestration/flows/rfea_ranking/etl.py`
- Test: `tests/test_rfea_ranking_state.py`

- [ ] **Step 1: Write failing state behavior tests**

```python
def test_delta_mode_reads_state_before_crawl():
    assert False


def test_state_upsert_contains_scope_and_last_page():
    assert False
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `uv run pytest tests/test_rfea_ranking_state.py -v`  
Expected: FAIL.

- [ ] **Step 3: Implement state helpers**

Add to flow:
- `_load_state_df()`
- `_state_for_scope(scope_key)`
- `_upsert_state(records)`

MVP upsert strategy:
- read existing `silver.rfea_ranking_state`
- union with new rows
- keep newest row per `scope_key`
- overwrite `silver.rfea_ranking_state`

- [ ] **Step 4: Implement mode logic**

- `full`: ignore checkpoint bounds
- `season`: only selected season scopes, full page traversal
- `delta`: resume from checkpoint and stop when no meaningful new rows

- [ ] **Step 5: Re-run tests**

Run: `uv run pytest tests/test_rfea_ranking_state.py -v`  
Expected: PASS.

### Task 7: End-to-end flow behavior tests and docs update

**Files:**
- Create: `tests/test_rfea_ranking_e2e.py`
- Modify: `README.md` (or command docs location in repo)

- [ ] **Step 1: Write failing e2e smoke tests**

```python
def test_rfea_flow_mode_season_runs_bronze_only():
    assert False


def test_rfea_flow_cli_parser_accepts_mode_and_season():
    from src.orchestration.flows.rfea_ranking.etl import RfeaRankingFlow
    assert RfeaRankingFlow.name == "rfea_ranking"
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `uv run pytest tests/test_rfea_ranking_e2e.py -v`  
Expected: FAIL.

- [ ] **Step 3: Implement concrete assertions and flow wiring checks**

Test assertions must verify:
- parser accepts `--mode` and `--season`
- bronze/silver/gold sequencing is correct
- export behavior when `--export` and gold non-empty

- [ ] **Step 4: Document new flow commands**

Add command examples:
- `uv run python -m src.orchestration.flows rfea-ranking --mode full`
- `uv run python -m src.orchestration.flows rfea-ranking --mode season --season 2025`
- `uv run python -m src.orchestration.flows rfea-ranking --mode delta --season 2025`

- [ ] **Step 5: Run targeted test suite**

Run:
`uv run pytest tests/test_rfea_ranking_connector.py tests/test_rfea_ranking_queries.py tests/test_rfea_ranking_flow.py tests/test_rfea_ranking_state.py tests/test_rfea_ranking_e2e.py -v`  
Expected: PASS.

### Task 8: Full verification before completion

**Files:**
- Modify: none expected (verification task)

- [ ] **Step 1: Run formatting and lint checks**

Run:
- `uv run black src/ tests/`
- `uv run isort src/ tests/`
- `uv run flake8 src/ tests/`

Expected: PASS.

- [ ] **Step 2: Run full test suite**

Run: `uv run pytest`  
Expected: PASS.

- [ ] **Step 3: Run DDL evolution**

Run: `uv run python -m src.orchestration.ddl --evolution`  
Expected: new tables evolve cleanly.

- [ ] **Step 4: Run flow smoke commands**

Run:
- `uv run python -m src.orchestration.flows rfea-ranking --layer bronze --mode season --season 2025`
- `uv run python -m src.orchestration.flows rfea-ranking --layer silver gold --mode season --season 2025`

Expected: bronze artifacts written, silver/gold tables populated, state table updated.

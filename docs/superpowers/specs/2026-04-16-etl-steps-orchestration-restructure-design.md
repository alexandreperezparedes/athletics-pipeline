# ETL Steps Protocol & Orchestration Restructure

**Date:** 2026-04-16
**Branch:** feat/delta-default-storage (or new branch)
**Status:** Approved design, pending implementation plan

---

## Motivation

Two problems to solve:

1. **`src/etl/` has no common interface.** `validate_data` and `transform_data` are callables with slightly different return shapes (one returns a tuple), and the generic transformation logic from the ADR query engine (`query.py`) lives in orchestration rather than ETL — unreachable by other pipelines.

2. **`src/orchestration/` mixes layers.** Generic infrastructure (`builder.py`, `query.py`), specific flow instances (`athletics_etl.py`, `adr_etl.py`), declarative configs (`adr_queries.py`), and the CLI (`flows.py`) all sit flat together. Hard to navigate.

---

## Design

### 1. Step Protocol (`src/etl/base.py`)

A single `Step` protocol defines the interface all ETL steps implement:

```python
from typing import Protocol
from pyspark.sql import DataFrame

class Step(Protocol):
    def run(self, df: DataFrame, entity: str) -> DataFrame: ...
```

All steps — both existing (`ValidateStep`, `TransformStep`) and new generic ones — conform to this. The `entity` parameter allows steps to branch on entity type when needed (e.g., athletes vs. performances).

**Return type standardisation:** steps always return a `DataFrame`. The validation report that `validate_data` previously returned as a tuple is dropped from the return value — the report goes to the logger instead. Module-level convenience aliases (`validate_data`, `transform_data`) are preserved as thin wrappers so existing callers outside the pipeline don't break.

---

### 2. Generic Steps (`src/etl/steps.py`)

The reusable transformation types extracted from `query.py` move to `src/etl/steps.py` alongside their spec dataclasses. This makes them source-agnostic and available to any pipeline, not just ADR.

**Spec dataclasses** (pure configuration, no logic):

| Dataclass | Purpose |
|---|---|
| `CastSpec` | Cast a column to a new type, optionally rename |
| `SplitArraySpec` | Split a string column by separator into a typed array |
| `ColumnSpec` | Extract a field from an exploded JSON row by positional index |
| `AggSpec` | One aggregation function for a groupBy step |
| `DerivedSpec` | A computed column via a Spark SQL expression |

**Step implementations** (each implements `Step`):

| Step class | Spec used | What it does |
|---|---|---|
| `CastStep` | `list[CastSpec]` | Type-casts top-level columns |
| `SplitArrayStep` | `list[SplitArraySpec]` | String column → typed array column |
| `ExplodeStep` | `list[ColumnSpec]`, optional `filter_expr` | JSON array-of-arrays → individual rows with typed columns |
| `AggregateStep` | `group_by: list[str]`, `list[AggSpec]` | GroupBy + aggregation |
| `DeriveStep` | `list[DerivedSpec]` | Adds derived columns via `sf.expr()` |

Steps are stateless once constructed. Their configuration is passed at construction time, not at `run()` time.

---

### 3. Existing Steps (`src/etl/validate.py`, `src/etl/transform.py`)

`DataValidator` and `DataTransformer` are refactored to expose a `run(df, entity) -> DataFrame` method, making them conform to the `Step` protocol. No logic changes — only the interface is standardised.

`ingest.py` and `export.py` are **not steps** — they sit at the pipeline boundary (sources and sinks) and are unchanged.

---

### 4. Orchestration Restructure (`src/orchestration/`)

```
src/orchestration/
├── flows.py              ← CLI entry point (unchanged)
├── core/
│   └── builder.py        ← build_flow factory + Prefect wrappers (unchanged logic)
└── flows/
    ├── __init__.py
    ├── athletics_etl.py  ← etl_flow instance (unchanged)
    └── adr/
        ├── __init__.py
        ├── etl.py        ← adr_etl_flow + Bronze ingest logic (from adr_etl.py)
        └── queries.py    ← step lists per Firestore collection (from adr_queries.py)
```

**Deleted:** `src/orchestration/query.py` — the engine is replaced by the generic Step implementations in `src/etl/steps.py`. `CollectionQuery` and its engine functions (`apply_silver_etl`, `apply_gold_etl`) are removed.

**`core/builder.py`** receives one logic change: `build_flow()` currently calls steps as plain callables (`fn(df, entity)`). After this refactor it calls `step.run(df, entity)` instead. The public signature of `build_flow()` is unchanged — it still accepts `connector`, `steps`, and `sink`.

---

### 5. ADR Pipeline (`orchestration/flows/adr/`)

**`adr/queries.py`** replaces `adr_queries.py`. Instead of `CollectionQuery` objects, it defines named step lists per collection:

```python
PROGRESS_STEPS = [
    CastStep([CastSpec("valor1RM", "double", "current_1rm"), ...]),
    SplitArrayStep([SplitArraySpec("evolucion1RM", ",", "double", "progression_1rm")]),
    DeriveStep([DerivedSpec("improvement", "round(current_1rm - previous_1rm, 2)"), ...]),
]
```

**`adr/etl.py`** keeps the ADR-specific Bronze ingest logic (Firebase → partitioned JSONL files) since that does not fit the `Step` protocol (it writes raw records, not DataFrames). Silver and Gold promotion loops use the step lists from `queries.py`.

> **Alternative considered:** Merge `queries.py` into `etl.py` (step lists defined inline at the top of the file). This removes one file and one layer of indirection. Preferred if the number of collections stays small or step specs are brief. The separation is kept in this iteration for readability; revisit once the migration is complete.

---

## What Changes, What Stays

| File | Action |
|---|---|
| `src/etl/base.py` | **New** — `Step` protocol |
| `src/etl/steps.py` | **New** — generic step classes + spec dataclasses |
| `src/etl/validate.py` | **Modified** — implements `Step` protocol, drops tuple return |
| `src/etl/transform.py` | **Modified** — implements `Step` protocol |
| `src/etl/ingest.py` | Unchanged |
| `src/etl/export.py` | Unchanged |
| `src/orchestration/query.py` | **Deleted** |
| `src/orchestration/adr_etl.py` | **Moved** → `orchestration/flows/adr/etl.py` |
| `src/orchestration/adr_queries.py` | **Replaced** → `orchestration/flows/adr/queries.py` (step lists) |
| `src/orchestration/athletics_etl.py` | **Moved** → `orchestration/flows/athletics_etl.py` |
| `src/orchestration/builder.py` | **Moved** → `orchestration/core/builder.py` |
| `src/orchestration/flows.py` | **Modified** — import paths updated to reflect new sub-package locations; CLI logic unchanged |

---

## Out of Scope

- Changes to `src/connectors/` (sources and sinks are not steps)
- Changes to `src/utils/`
- Changes to `configs/`
- Adding new Firestore collections

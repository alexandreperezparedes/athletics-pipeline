# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Commands

**Setup:**
```bash
uv sync                          # Create venv + install all dependencies
```

**Run pipelines:**
```bash
# Athletes dimension (canonical roster + alias lookup, drives cascade)
uv run python -m src.orchestration.flows athletes
uv run python -m src.orchestration.flows athletes --layer silver gold

# Sprint trials medallion pipeline
uv run python -m src.orchestration.flows sprint-trials
uv run python -m src.orchestration.flows sprint-trials --layer silver gold --date 20251117

# ADR (Firebase) medallion pipeline
uv run python -m src.orchestration.flows adr
uv run python -m src.orchestration.flows adr --collections encoder_sessions

# Export with profile selection (default: sample)
uv run python -m src.orchestration.flows athletes --layer gold --export --export-profile sample
uv run python -m src.orchestration.flows sprint-trials --layer gold --export --export-profile real
uv run python -m src.orchestration.flows adr --layer gold --export --export-profile real

# Sync exports to website (2-step: export to profile, then sync to website)
uv run python -m src.orchestration.flows export-sync --profile sample
uv run python -m src.orchestration.flows export-sync --profile real

# Catalog DDL (create silver/gold databases, evolve schemas, reset)
uv run python -m src.orchestration.ddl
uv run python -m src.orchestration.ddl --evolution
uv run python -m src.orchestration.ddl --reset
```

**Tests:**
```bash
uv run pytest                                      # all tests
uv run pytest tests/test_athletes_flow.py -v      # athletes flow tests
uv run pytest tests/test_connectors.py -v         # connector tests only
uv run pytest --cov=src --cov-report=html         # with coverage
```

**Lint / format:**
```bash
uv run black src/ tests/
uv run isort src/ tests/
uv run flake8 src/ tests/
uv run mypy src/
```

## Architecture

This is a **Medallion ETL pipeline** (Bronze → Silver → Gold) framework built on PySpark with Delta Lake as the default storage format. Three real `BaseFlow` subclasses are registered in `src/orchestration/flows/__init__.py`:

- **Athletes** (`src/orchestration/flows/athletes/`) — canonical dimension built from `data/raw/athletes/athletes.csv`. Bronze: hash-tracked partitioned copy. Silver: `silver.athletes` — one row per `(athlete_id, alias_normalized)` produced by exploding the pipe-separated `aliases` column, unpivoting the four name columns, and concatenating `name`+`lastname`. Gold: `gold.athletes` — the canonical roster dimension (one row per `id`). `AthletesFlow.dependants` declares that a silver rebuild triggers gold-only re-runs of `SprintTrialsFlow` and `AdrFlow` so their `LookupStep`s see fresh aliases.
- **Sprint trials** (`src/orchestration/flows/sprint_trials/`) — raw CSV drops in `data/raw/sprint_trials/` → `RawFileIngestor` (hash-deduplicated, date-partitioned Bronze) → silver/gold Delta tables. Gold appends a `LookupStep` joining `athlete_name` against `silver.athletes` to attach `athlete_id`.
- **ADR** (`src/orchestration/flows/adr/`) — Firebase Firestore collections (`adr-encoder` project) → JSONL Bronze (Hive-partitioned) → silver/gold Delta tables, one per logical collection (`encoder_sessions`, `jumping_sessions`, `progress`, `velocity_profiles`). Gold appends a `LookupStep` joining `_athlete_name` (attached upstream by `FirebaseConnector`) against `silver.athletes`.

Cross-flow joins go through Spark catalog reads of `silver.athletes`; no flow ever writes outside its own namespace.

Silver and Gold are written as Delta tables (`silver.<name>`, `gold.<name>`) into `data/warehouse/` via the Hive catalog in `data/metastore/`. Silver carries only `_updated_at` as pipeline-meta; Gold strips all pipeline-meta (Delta history is the lineage record).

### Key design decisions

- **Connector abstraction** (`src/connectors/`): abstract `SourceConnector` / `SinkConnector` ABCs with concrete implementations for CSV, Excel, JSON, Delta, and Firebase (Firestore). `RestApiConnector` is the abstract base for REST sources. Concrete connectors are imported directly — no string-keyed factory.
- **Singleton SparkSession** (`src/utils/config.py` → `AppConfig`): one session per process, local[*] mode, Arrow optimization, Delta Lake extensions, Hive catalog with embedded Derby metastore. Access via `from src.utils.config import config; config.get_spark()`.
- **Orchestration** (`src/orchestration/`): a single `BaseFlow` ABC pattern. Each flow subclasses `BaseFlow`, exposes `name` / `help` / `add_subparser` / `run`, and is auto-registered by `flows/__init__.py` for the CLI. `BaseFlow.dependants` is a list of `Dependant(factory, triggered_by_layer, layers_to_run)` declarations — when a flow finishes its `triggered_by_layer`, the cascade runs each dependant's listed layers. Prefect 3.x `@task` / `@flow` decorators are applied conditionally at import time when Prefect is installed.
- **Generic Step library** (`src/etl/steps.py`): `CastStep`, `RenameStep`, `DeriveStep`, `SelectStep`, `DropStep`, `FilterStep`, `ExplodeStep`, `ExplodeArrayStep`, `SplitArrayStep`, `UnpivotStep`, `UnionStep`, `NormalizeStep`, `LookupStep`, `AggregateStep`. The real pipelines compose these declaratively in `*/queries.py` rather than writing per-entity code. `LookupStep` reads a Spark catalog table (e.g. `silver.athletes`), normalizes the join key with the shared `_normalize_column` native-Spark expression (parity with `src/utils/text.py::normalize_name` for common Latin-script accents, no UDF), and projects a single right-side column (typically `athlete_id`) onto the input.
- **Warehouse contract** (`src/orchestration/ddl/tables.py`): SQL DDL strings for every silver and gold table. The DDL package is the unique creator of catalog tables — `DeltaSink.run(table=...)` writes to the deterministic `data/warehouse/<schema>/<table>` path and rejects schema drift (no `overwriteSchema=true`). Run `uv run python -m src.orchestration.ddl` once after a fresh clone or `--reset`. Schema changes are paired with an `ALTER TABLE` in `evolution.py::CHANGES`. Bronze remains unstructured (files only).
- **Configuration** (`configs/config.yaml`): `paths.*` defines Bronze/Gold directories; `export_profile` (default: `sample`) selects export destination; `exports` maps profile names to output paths (`sample: "data/export/sample"`, `real: "data/export/real"`). Use `--export-profile` CLI flag to override the default profile for exports.

### PySpark version constraint

Use **PySpark 3.5.x only** — PySpark 4.x has a `socketserver` incompatibility on Windows that causes failures.

### SPARK_HOME conflict

`src/utils/config.py` explicitly unsets `SPARK_HOME` at import time. This is intentional: if a system-level Spark installation is present (e.g. Spark 3.4.x at `C:\Program Files\spark\`), PySpark would use those JARs instead of its own bundled 3.5.x JARs, causing `pandasStructHandlingMode` JVM/Python version mismatches. The project must use its own bundled JARs.

### Athlete name → `athlete_id` join

The `LookupStep` in `gold.sprint_trials` and `gold.adr_*` joins on `normalize_name(<input column>) == silver.athletes.alias_normalized`. To keep the join hit-rate high, `silver.athletes` is intentionally one-row-per-alias (not one row per athlete) and includes both human-curated aliases (pipe-separated `aliases` column in the raw CSV) and synthetic ones (each name component, plus `name + " " + lastname`). Unmatched names land as `NULL` in `athlete_id` rather than failing the run — fix by adding the missing alias to the raw roster CSV and re-running `athletes` (the cascade will refresh downstream golds automatically).

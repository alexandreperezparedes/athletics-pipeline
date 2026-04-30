# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Commands

**Setup:**
```bash
uv sync                          # Create venv + install all dependencies
```

**Run the pipeline:**
```bash
# Legacy direct path (athletes / events / performances from data/sample/)
uv run python -m src.orchestration.flows run --entity athletes
uv run python -m src.orchestration.flows run --entity events
uv run python -m src.orchestration.flows run --entity performances

# Same flow via Prefect (requires Prefect installed)
uv run python -m src.orchestration.flows prefect --entity athletes

# Sprint trials medallion pipeline
uv run python -m src.orchestration.flows sprint-trials
uv run python -m src.orchestration.flows sprint-trials --layer silver gold --date 20251117

# ADR (Firebase) medallion pipeline
uv run python -m src.orchestration.flows adr
uv run python -m src.orchestration.flows adr --collections encoder_sessions

# Catalog DDL (create silver/gold databases, evolve schemas, reset)
uv run python -m src.orchestration.ddl
uv run python -m src.orchestration.ddl --evolution
uv run python -m src.orchestration.ddl --reset
```

**Tests:**
```bash
uv run pytest                                      # all tests
uv run pytest tests/test_etl.py -v                # ETL tests only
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

This is a **Medallion ETL pipeline** (Bronze → Silver → Gold) framework built on PySpark with Delta Lake as the default storage format. The real working pipelines are:

- **Sprint trials** (`src/orchestration/flows/sprint_trials/`) — raw CSV drops in `data/raw/sprint_trials/` → `RawFileIngestor` (hash-deduplicated, date-partitioned Bronze) → silver/gold Delta tables.
- **ADR** (`src/orchestration/flows/adr/`) — Firebase Firestore collections (`adr-encoder` project) → JSONL Bronze (Hive-partitioned) → silver/gold Delta tables, one per logical collection (`encoder_sessions`, `jumping_sessions`, `progress`, `velocity_profiles`).

The `athletes` / `events` / `performances` entities and their `data/sample/*.csv` files are an early example used to scaffold the framework (`DataIngestor`, `DataValidator`, `DataTransformer`, `DataExporter`, `_run_pipeline`); they are not a production pipeline. Treat them as demo wiring — useful to see the layer contracts in action, not as the canonical shape for new pipelines.

Silver and Gold are written as Delta tables (`silver.<name>`, `gold.<name>`) into `data/warehouse/` via the Hive catalog in `data/metastore/`. Each layer adds `_layer` / `_*_at` metadata columns.

### Key design decisions

- **Connector abstraction** (`src/connectors/`): abstract `SourceConnector` / `SinkConnector` ABCs with concrete implementations for CSV, Excel, JSON, Delta, REST APIs (generic + Firebase). `get_connector()` / `get_sink()` factories select by name (note: unknown names silently fall back to CSV).
- **Singleton SparkSession** (`src/utils/config.py` → `AppConfig`): one session per process, local[*] mode, Arrow optimization, Delta Lake extensions, Hive catalog with embedded Derby metastore. Access via `from src.utils.config import config; config.get_spark()`.
- **Orchestration** (`src/orchestration/`): two coexisting flow patterns — `build_flow()` factory (used only by the demo `flows/athletics_etl.py`) and the `BaseFlow` ABC (used by `SprintTrialsFlow` and `AdrFlow`). Prefect 3.x decorators are applied conditionally at import time when Prefect is installed.
- **Generic Step library** (`src/etl/steps.py`): `CastStep`, `RenameStep`, `DeriveStep`, `ExplodeStep`, `SplitArrayStep`, `AggregateStep`. The real pipelines compose these declaratively in `*/queries.py` rather than writing per-entity code.
- **Configuration** (`configs/config.yaml`): only `paths.*` and `export.formats` are currently consumed. `configs/schema.json` and the `processing` / `validation` / `logging` blocks of `config.yaml` exist but are not read by any code today.

### PySpark version constraint

Use **PySpark 3.5.x only** — PySpark 4.x has a `socketserver` incompatibility on Windows that causes failures.

### SPARK_HOME conflict

`src/utils/config.py` explicitly unsets `SPARK_HOME` at import time. This is intentional: if a system-level Spark installation is present (e.g. Spark 3.4.x at `C:\Program Files\spark\`), PySpark would use those JARs instead of its own bundled 3.5.x JARs, causing `pandasStructHandlingMode` JVM/Python version mismatches. The project must use its own bundled JARs.

### Demo entity types

The example pipeline supports `athletes`, `events`, `performances`, with sample CSVs in `data/sample/`. `configs/schema.json` defines JSON Schema Draft 7 shapes for these but is not loaded by the code — the validation that runs is the ad-hoc column-presence check inside `DataValidator.validate_athletes`.

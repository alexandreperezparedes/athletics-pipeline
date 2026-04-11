# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Commands

**Setup:**
```bash
uv sync                          # Create venv + install all dependencies
```

**Run the pipeline:**
```bash
python main.py data/sample/athletes_sample.csv athletes
python main.py data/sample/events_sample.csv events
python main.py data/sample/performances_sample.csv performances

# Via orchestration module
uv run python -m src.orchestration.flows run --entity athletes
uv run python -m src.orchestration.flows prefect --entity athletes  # requires Prefect installed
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

This is a **Medallion ETL pipeline** (Bronze → Silver → Gold) for athletics data (athletes, events, performances), built on PySpark.

### Data flow

```
Source (CSV/Excel)
  → [Bronze] DataIngestor   (src/etl/ingest.py)    — raw data + metadata
  → [Silver] DataValidator  (src/etl/validate.py)  — deduplicated, validated
  → [Gold]   DataTransformer(src/etl/transform.py) — enriched, standardized
  → [Export] DataExporter   (src/etl/export.py)    — CSV/JSON outputs
```

Each layer saves its output under `data/{bronze,silver,gold}/` and adds `_layer` / `_*_at` metadata columns.

### Key design decisions

- **Connector abstraction** (`src/connectors/`): abstract base class + CSV and Excel concrete implementations. A `get_connector()` factory selects the right one by file extension. Excel files are read via pandas and converted to Spark DataFrames.
- **Singleton SparkSession** (`src/utils/config.py` → `AppConfig`): one session per process, local[*] mode, Arrow optimization enabled. All ETL classes use `AppConfig.get_spark()`.
- **Orchestration** (`src/orchestration/flows.py`): runs the pipeline directly or wraps it in Prefect 3.x tasks/flows at runtime depending on whether Prefect is installed.
- **Configuration** (`configs/config.yaml` + `configs/schema.json`): all paths, logging, validation rules, and export formats live here. `schema.json` defines JSON Schema Draft 7 for athletes, events, and performances.

### PySpark version constraint

Use **PySpark 3.5.x only** — PySpark 4.x has a `socketserver` incompatibility on Windows that causes failures.

### SPARK_HOME conflict

`src/utils/config.py` explicitly unsets `SPARK_HOME` at import time. This is intentional: if a system-level Spark installation is present (e.g. Spark 3.4.x at `C:\Program Files\spark\`), PySpark would use those JARs instead of its own bundled 3.5.x JARs, causing `pandasStructHandlingMode` JVM/Python version mismatches. The project must use its own bundled JARs.

### Entity types

Three supported entities: `athletes`, `events`, `performances`. Each has a corresponding schema in `configs/schema.json` and sample data in `data/sample/`.

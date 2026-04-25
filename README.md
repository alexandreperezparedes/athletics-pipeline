# Athletics Data Pipeline

A PySpark ETL framework following the Medallion architecture (Bronze → Silver → Gold) with Delta Lake as the default storage format. The repository hosts two real pipelines (sprint trials and ADR Firebase) plus a small example pipeline used to scaffold the framework.

## Medallion Layers

- **🥉 Bronze**: Raw data as ingested from sources, hash-tracked or date-partitioned.
- **🥈 Silver**: Cleaned, typed, deduplicated. Stored as Delta tables under `silver.<name>`.
- **🥇 Gold**: Enriched and analysis-ready. Stored as Delta tables under `gold.<name>`.

## Project Structure

```
athletics-pipeline/
├── configs/                # config.yaml (paths, export formats)
├── data/
│   ├── raw/                # drop zone for sprint trials raw CSVs
│   ├── bronze/             # hash-deduped or partitioned bronze
│   ├── warehouse/          # Delta tables (silver.* / gold.*)
│   ├── metastore/          # embedded Derby Hive metastore
│   ├── gold/               # optional flat-file exports
│   └── sample/             # demo CSVs (athletes / events / performances)
├── src/
│   ├── connectors/         # SourceConnector + SinkConnector ABCs and concrete impls
│   │   ├── sources/        # csv, excel, json, delta, rest_api, api, firebase
│   │   └── sinks/          # csv, excel, json, delta
│   ├── etl/                # Step ABC + generic Step library + legacy demo classes
│   ├── orchestration/
│   │   ├── core/           # build_flow factory, BaseFlow ABC, TaskWrapper
│   │   ├── ddl/            # catalog DDL: create databases, evolve schemas, reset
│   │   └── flows/
│   │       ├── athletics_etl.py     # demo flow built via build_flow()
│   │       ├── sprint_trials/       # SprintTrialsFlow + step queries
│   │       └── adr/                 # AdrFlow + step queries (Firebase)
│   └── utils/              # config singleton (Spark + paths)
├── tests/                  # pytest suite (Spark-backed)
├── notebooks/              # ad-hoc analysis
└── logs/                   # loguru output
```

## Pipelines

| Name | Source | Bronze layout | Silver/Gold |
|------|--------|---------------|-------------|
| `sprint_trials` | CSVs in `data/raw/sprint_trials/` | `data/bronze/sprint_trials/partition=YYYYMMDD/<file>.csv`, hash-tracked in `bronze.raw_ingestion_log` | `silver.sprint_trials`, `gold.sprint_trials` |
| `adr` | Firebase Firestore (`adr-encoder` project) | `data/bronze/adr/<collection>/partition=YYYYMMDD/*.jsonl` | `silver.adr_<collection>`, `gold.adr_<collection>` |
| `athletics_etl` (demo) | `data/sample/<entity>_sample.csv` | flat CSV at `data/bronze/<entity>_<ts>.csv` | `silver.<entity>`, `gold.<entity>` |

`athletes` / `events` / `performances` are demo entities used to scaffold the framework. Use them as a reference for how layers compose, not as a production blueprint.

## Requirements

- Python 3.9+ (3.11 recommended)
- `uv` (fast package/task runner)
- PySpark 3.5.x — PySpark 4.x has Windows `socketserver` issues; `pyproject.toml` pins `pyspark>=3.5.0,<3.5.8`
- Delta Lake `delta-spark>=3.2.0,<3.3.0`
- On Windows: `winutils.exe` + `hadoop.dll` at `C:/hadoop/bin` (loaded by `src/utils/config.py`)
- See `pyproject.toml` for the full dependency list

## Installation

### 1. Install `uv`
```powershell
# Option 1: official install script (recommended)
powershell -c "irm https://astral.sh/uv/install.ps1 | iex"

# Option 2: with pip
pip install uv

# Option 3: using winget (Windows)
winget install --id=astral-sh.uv -e
```

### 2. Set up the project
```powershell
# Create a virtual environment and install dependencies in one step
uv sync

# Or manually:
uv venv
.venv\Scripts\activate
uv pip install -e ".[dev]"
```

### 3. Configure environment variables (optional)
```powershell
Copy-Item .env.example .env
notepad .env
```

## Usage

All pipelines are dispatched through the orchestration CLI: `python -m src.orchestration.flows`.

### Sprint trials
```powershell
# Drop CSVs into data/raw/sprint_trials/, then:
uv run python -m src.orchestration.flows sprint-trials                                    # all layers
uv run python -m src.orchestration.flows sprint-trials --layer bronze                     # only ingest
uv run python -m src.orchestration.flows sprint-trials --layer silver gold --date 20251117
uv run python -m src.orchestration.flows sprint-trials --export                           # also write JSON to data/gold/
```

### ADR (Firebase)
```powershell
# Set adr_user / adr_password in .env first.
uv run python -m src.orchestration.flows adr
uv run python -m src.orchestration.flows adr --collections encoder_sessions
uv run python -m src.orchestration.flows adr --layer silver gold --date 20260101
```

### Demo (athletes / events / performances)
```powershell
uv run python -m src.orchestration.flows run --entity athletes
uv run python -m src.orchestration.flows run --entity events
uv run python -m src.orchestration.flows run --entity performances --export   # opt-in flat-file export

# Same demo, dispatched through Prefect (requires `uv pip install prefect`)
uv run python -m src.orchestration.flows prefect --entity athletes
```

### Catalog DDL
```powershell
uv run python -m src.orchestration.ddl              # create silver / gold databases
uv run python -m src.orchestration.ddl --evolution  # apply additive ALTERs from CHANGES list
uv run python -m src.orchestration.ddl --reset      # drop all silver/gold tables (keeps databases)
```

### Use modules directly
```python
from src.utils.config import config
from src.etl.ingest import ingest_data
from src.etl.validate import validate_data
from src.etl.transform import transform_data
from src.etl.export import export_data

spark = config.get_spark()

df_bronze = ingest_data('data/sample/athletes_sample.csv', 'athletes')
df_silver = validate_data(df_bronze, 'athletes')      # returns a single DataFrame
df_gold   = transform_data(df_silver, 'athletes')
exported  = export_data(df_gold, 'athletes_final')    # dict {format: path}
df_gold.show(5)
```

### Configuration
Only `paths.*` and `export.formats` in `configs/config.yaml` are read by the code today. The `processing`, `validation`, and `logging` blocks and `configs/schema.json` are not currently wired up.

## Development

### Run tests
```powershell
# Run tests with uv (ensures correct environment)
uv run pytest

# Or activate venv first
.venv\Scripts\activate
pytest -v

# With coverage (if pytest-cov installed)
uv run pytest --cov=src --cov-report=html
```

### Connector tests

 - **What they cover**: the repository includes focused unit tests for the ingestion connectors (`CSVConnector`, `ExcelConnector`) and the `ingest_with_connector` helper. These tests validate that connectors return a **PySpark DataFrame**, attach lightweight ingest metadata (`_source_file`, `_ingest_timestamp`, `_sheet_name`), and that the ingestion helper can run without persisting to Bronze (use `write_to_bronze=False`).

 - **Run only connector tests**:
```powershell
uv run pytest tests/test_connectors.py -v
```

 - **Dependencies**: tests use `pyspark` (3.5.x) and `openpyxl` for Excel-related tests. Ensure your environment has these installed. Run `uv sync` or `uv pip install -e ".[dev]"` to install all dependencies.

 - **Notes**: connector tests avoid writing files to `data/bronze/` by passing `write_to_bronze=False`. On Windows, PySpark may show Hadoop native library warnings - these can be safely ignored for local development.

### Code formatting
```powershell
# With environment activated
black src/ tests/
isort src/ tests/
flake8 src/ tests/

# Or use uv run
uv run black src/ tests/
uv run isort src/ tests/
uv run flake8 src/ tests/
```

### Adding dependencies
```powershell
# Add to pyproject.toml dependencies and install
uv add <package-name>

# Or install manually and sync
uv pip install <package-name>
uv pip freeze > requirements.txt

# Development dependencies
uv add --dev pytest-mock

# Sync environment with pyproject.toml
uv sync
```

### Contributing
1. Create a feature branch
2. Make changes
3. Run tests: `pytest`
4. Format code: `black src/ tests/`
5. Open a Pull Request

## License

MIT License

## System diagram

```
        ┌──────────────────────────────────┐
        │  Sources                         │
        │   • CSV drops (data/raw/*)       │
        │   • Firebase Firestore           │
        │   • Excel / generic REST APIs    │
        └───────────────┬──────────────────┘
                        │
                   [BRONZE INGEST]
                        │  RawFileIngestor / FirebaseConnector / DataIngestor
                        ▼
        ┌──────────────────────────────────┐
        │  data/bronze/<source>/           │
        │   partition=YYYYMMDD/...         │
        └───────────────┬──────────────────┘
                        │
                  [SILVER STEPS]
                        │  Step ABC: Cast / Rename / Explode / SplitArray / Derive / Aggregate
                        ▼
        ┌──────────────────────────────────┐
        │  silver.<name>  (Delta)          │
        │  → data/warehouse/silver/...     │
        └───────────────┬──────────────────┘
                        │
                   [GOLD STEPS]
                        ▼
        ┌──────────────────────────────────┐
        │  gold.<name>  (Delta)            │
        │  → data/warehouse/gold/...       │
        └───────────────┬──────────────────┘
                        │
                   [optional EXPORT]
                        ▼
              data/gold/<name>.{csv,json,xlsx}
```

Main components
- `configs/config.yaml`: paths and export formats (only `paths.*` and `export.formats` are consumed today).
- `data/`: `raw/`, `bronze/`, `warehouse/` (Delta tables), `metastore/` (Derby), `sample/`, `gold/` (optional flat exports).
- `src/connectors/`: source + sink connectors with ABCs in `sources/base.py` and `sinks/base.py`.
- `src/etl/`: `Step` ABC (`base.py`), generic Step library (`steps.py`), `RawFileIngestor` for hash-deduplicated ingest, plus the demo `DataIngestor` / `DataValidator` / `DataTransformer` / `DataExporter`.
- `src/orchestration/core/`: `build_flow()` factory and `BaseFlow` ABC.
- `src/orchestration/flows/`: `athletics_etl.py` (demo), `sprint_trials/`, `adr/`. The package `__init__.py` is also the CLI entry point.
- `src/orchestration/ddl/`: catalog DDL (`__main__.py` dispatches `silver.py` + `gold.py`, `--evolution`, or `--reset`).
- `src/utils/config.py`: `AppConfig` singleton (Spark session, paths, Hive metastore, Delta extensions).
- `scripts/prefect_start.sh`: convenience script to install Prefect, start the server, and run the demo via Prefect.
- `pyproject.toml`: dependencies. The `[project.optional-dependencies] dev` group contains Prefect and async DB drivers.

Logs and observability
- Directory: `logs/` (`.gitkeep` is committed; actual log files are gitignored).
- Configure loguru rotation/retention for production, e.g. `logger.add('logs/app.log', rotation='10 MB', retention='7 days')`.

Where to look to modify behavior
- Sprint trials flow: `src/orchestration/flows/sprint_trials/etl.py` + `queries.py`
- ADR flow: `src/orchestration/flows/adr/etl.py` + `queries.py`
- Demo flow: `src/orchestration/flows/athletics_etl.py` and `src/orchestration/flows/__init__.py::_run_pipeline`
- Generic step implementations: `src/etl/steps.py`
- Spark / Delta / Hive bootstrap: `src/utils/config.py`

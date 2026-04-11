# Athletics Data Pipeline

An ETL pipeline following the Medallion architecture to process and analyze athletics data.

## Overview

This repository provides a simple and modern ETL pipeline using the **Medallion architecture** (Bronze/Silver/Gold) to manage athletics data:

### 🏅 Medallion Layers

- **🥉 Bronze**: Raw data as ingested from sources
- **🥈 Silver**: Validated and cleaned data (correct schema, duplicates removed)
- **🥇 Gold**: Enriched and transformed data ready for analysis and consumption

## Project Structure

```
athletics-pipeline/
├── configs/          # Configuration files
│   ├── config.yaml   # Main configuration
│   └── schema.json   # Validation schema
├── data/             # Medallion storage
│   ├── bronze/       # 🥉 Raw ingested data
│   ├── silver/       # 🥈 Cleaned & validated data
│   ├── gold/         # 🥇 Business-ready data
│   └── sample/       # Example/sample data
├── src/              # Source code
│   ├── etl/          # ETL modules
│   │   ├── ingest.py     # Bronze layer
│   │   ├── validate.py   # Bronze → Silver
│   │   ├── transform.py  # Silver → Gold
│   │   └── export.py     # Gold outputs if necessary
│   └── utils/        # Utilities
├── tests/            # Unit tests
├── notebooks/        # Jupyter notebooks for analysis
└── logs/             # Log files
```

## Data Flow

```
Source Data (CSV/Excel)
        ↓
    [INGEST]
        ↓
   🥉 BRONZE (Raw data as-is)
        ↓
   [VALIDATE & CLEAN]
        ↓
   🥈 SILVER (Clean & validated)
        ↓
   [TRANSFORM & ENRICH]
        ↓
   🥇 GOLD (Business-ready)
        ↓
   [EXPORT]
        ↓
   Outputs (CSV/Excel/JSON)
```

## Requirements

- Python 3.11+
- `uv` (fast package/task runner)
- PySpark 3.5.x (note: PySpark 4.x has Windows compatibility issues)
- See `pyproject.toml` for a full list of dependencies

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

### Run the full pipeline
```powershell
# With the environment activated
python main.py data/sample/athletes_sample.csv athletes

# Process other sample files
python main.py data/sample/events_sample.csv events
python main.py data/sample/performances_sample.csv performances
```

### Use modules directly
```python
from src.etl.ingest import ingest_data
from src.etl.validate import validate_data
from src.etl.transform import transform_data
from src.etl.export import export_data
from src.spark.session import get_spark

# Initialize Spark session
spark = get_spark()

# Step-by-step pipeline (returns PySpark DataFrames)
df = ingest_data('data/raw/athletes.csv', 'athletes')
df_clean, report = validate_data(df, 'athletes')
df_transformed = transform_data(df_clean, 'athletes')
exported = export_data(df_transformed, 'athletes_final')

# View results
df_transformed.show(5)
```

### Configuration
Edit `configs/config.yaml` to adjust pipeline parameters.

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

This section provides a quick overview of the project structure and how the main components interact.

ASCII diagram

```
              ┌──────────────┐
              │   Sources    │  (CSV / Excel / APIs)
              └──────┬───────┘
                     │
                  [INGEST]
                     │
              ┌──────┴──────┐
              │   data/     │
              │  (Bronze)   │  <- `src/etl/ingest.py`
              └──────┬──────┘
                     │
               [VALIDATE/CLEAN]
                     │
              ┌──────┴──────┐
              │   data/     │
              │  (Silver)   │  <- `src/etl/validate.py`
              └──────┬──────┘
                     │
              [TRANSFORM/ENRICH]
                     │
              ┌──────┴──────┐
              │   data/     │
              │   (Gold)    │  <- `src/etl/transform.py`, `src/etl/export.py`
              └──────┬──────┘
                     │
                 [EXPORT]
                     │
         ┌───────────┴──────────────┐
         │ outputs/ (csv/json/xlsx) │
         └──────────────────────────┘
```

Main components
- `configs/`: parameters and schemas (`config.yaml`, `schema.json`).
- `data/`: Medallion storage (`bronze/`, `silver/`, `gold/`, `sample/`).
- `src/etl/`: ETL modules (ingest, validate, transform, export).
- `src/orchestration/flows.py`: orchestration flow (works with Prefect 3.x if installed).
- `src/utils/`: utilities (I/O, serialization, schema helpers).
- `logs/`: runtime log files (configured with `loguru`).
- `scripts/`: helper scripts (e.g. `start-prefect.ps1`) for local runs.
- `pyproject.toml`: dependencies and build configuration (check `optional-dependencies` for Prefect and async drivers).

Quick run
- Run pipeline without an orchestrator (direct mode):
```powershell
uv run python -m src.orchestration.flows --direct
# Or run ETL modules directly:
uv run python -c "from src.etl.ingest import ingest_data; ..."
```
- Run with Prefect locally:
```powershell
# Start Prefect server (helper script if present)
.\scripts\start-prefect.ps1
# Or set an async DB URL and start Prefect manually (sqlite+aiosqlite)
$env:PREFECT_SERVER_DATABASE_CONNECTION_URL='sqlite+aiosqlite:///./prefect_server.db'
prefect orion start
# Then run/deploy flows from `src/orchestration/flows.py` or via Prefect CLI
```

Logs and observability
- Directory: `logs/` (contains `.gitkeep` by default if no logs are present).
- View current log files (PowerShell):
```powershell
Get-ChildItem -Path .\logs -File
Get-Content -Path .\logs\app.log -Wait -Tail 200
```
- Recommendation: configure rotation/retention for production (e.g. `logger.add('logs/app.log', rotation='10 MB', retention='7 days')`).

Where to look to modify behavior
- Flows & orchestration: `src/orchestration/flows.py`
- Ingest: `src/etl/ingest.py`
- Validate: `src/etl/validate.py`
- Transform: `src/etl/transform.py`
- Export: `src/etl/export.py`
- I/O & JSON/Timestamp serialization: `src/utils/io.py`

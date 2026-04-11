# Quickstart Guide - Athletics Pipeline

## 🏅 Medallion Architecture

This project follows the standard Medallion architecture used in industry:

- **🥉 Bronze**: Raw data as ingested
- **🥈 Silver**: Validated and cleaned data
- **🥇 Gold**: Transformed data ready for analysis

## Prerequisites
- Python 3.11 or higher (required for PySpark compatibility)
- `uv` (fast Python package manager)
- Note: PySpark 4.x has Windows compatibility issues, we use 3.5.x

## Install `uv`

### Option 1: PowerShell (recommended)
```powershell
powershell -c "irm https://astral.sh/uv/install.ps1 | iex"
```

### Option 2: Using pip
```powershell
pip install uv
```

### Option 3: Using winget
```powershell
winget install --id=astral-sh.uv -e
```

### Verify installation
```powershell
uv --version
```

## Project setup

### 1. One-step setup (recommended)
```powershell
# Create venv and install all dependencies automatically
uv sync

# Activate the environment
.venv\Scripts\activate
```

### 2. Manual setup (alternative)
```powershell
# Create venv
uv venv

# Activate
.venv\Scripts\activate

# Install dependencies
uv pip install -e ".[dev]"
```

### 3. Configure environment variables
```powershell
# Copy the example file
Copy-Item .env.example .env

# Edit .env with your settings
notepad .env
```

### 3. Verify setup
```powershell
# Run tests (ensures correct environment)
uv run pytest -v

# See installed packages
uv pip list

# Verify PySpark installation
uv run python -c "from pyspark.sql import SparkSession; print('PySpark OK')"
```

## 4. Try the pipeline with sample data

### Process athletes
```powershell
# With environment activated
python main.py data/sample/athletes_sample.csv athletes

# Or use uv run
uv run python main.py data/sample/athletes_sample.csv athletes
```

### Process events
```powershell
uv run python main.py data/sample/events_sample.csv events
```

### Process performances
```powershell
uv run python main.py data/sample/performances_sample.csv performances
```

## Verify results

The pipeline writes data to the different Medallion layers:

### 📁 Data layout
- `data/bronze/` - 🥉 Raw ingested data
- `data/silver/` - 🥈 Validated & cleaned data
- `data/gold/` - 🥇 Final outputs (CSV, Excel, JSON)
- `logs/` - Execution logs

### 🔍 Inspect per-layer outputs
```bash
# List Bronze (raw)
ls data/bronze/

# List Silver (validated)
ls data/silver/

# List Gold (final)
ls data/gold/
```

## Use modules per layer

### Bronze: ingest only
```python
from src.etl.ingest import ingest_data
from src.spark.session import get_spark

# Initialize Spark (required)
spark = get_spark()

# Ingest to Bronze (returns PySpark DataFrame)
df_bronze = ingest_data('data/sample/athletes_sample.csv', 'athletes')
df_bronze.show(5)  # Display first 5 rows
print(f"Records: {df_bronze.count()}")
```

### Silver: validation (Bronze → Silver)
```python
from src.etl.validate import validate_data

# Validate and promote to Silver
df_silver, report = validate_data(df_bronze, 'athletes')
print(report)
df_silver.show(5)
```

### Gold: transformation (Silver → Gold)
```python
from src.etl.transform import transform_data

# Transform and promote to Gold
df_gold = transform_data(df_silver, 'athletes')
df_gold.show(5)
df_gold.printSchema()  # View schema
```

### Export: exporting from Gold
```python
from src.etl.export import export_data

# Export from Gold (CSV and JSON)
exported = export_data(df_gold, 'athletes_final', formats=['csv', 'json'])
print(exported)  # Shows exported file paths
```

## Run tests

```powershell
# All tests (recommended - uses correct environment)
uv run pytest -v

# Specific test file
uv run pytest tests/test_etl.py -v

# Connector tests only
uv run pytest tests/test_connectors.py -v

# With coverage (if pytest-cov installed)
uv run pytest --cov=src --cov-report=html
```

### Note about Windows and PySpark
You may see Hadoop native library warnings on Windows - these are harmless for local development:
```
WARN NativeCodeLoader: Unable to load native-hadoop library
```

## 6. Analysis with Jupyter

```powershell
# Install Jupyter if not already installed
uv pip install jupyter

# Open the example notebook
jupyter notebook notebooks/analysis_example.ipynb

# Or use JupyterLab
jupyter lab
```

**Note**: In notebooks, always initialize Spark first:
```python
from src.spark.session import get_spark
spark = get_spark()
```

## Useful `uv` commands

### Dependency management
```powershell
# Add a dependency
uv pip install <package-name>

# Install multiple packages at once
uv pip install pandas numpy matplotlib

# Upgrade a package
uv pip install --upgrade <package-name>

# Remove a dependency
uv pip uninstall <package-name>

# Install from requirements.txt
uv pip install -r requirements.txt

# Freeze current environment
uv pip freeze > requirements-freeze.txt
```

### Virtual environments
```powershell
# Create a venv
uv venv

# Create with a specific Python version
uv venv --python 3.11

# Remove venv
Remove-Item -Recurse -Force .venv

# Recreate from scratch
Remove-Item -Recurse -Force .venv
uv venv
uv pip install -e ".[dev]"
```

### Development tools
```powershell
# Format code with Black
black src/ tests/

# Sort imports with isort
isort src/ tests/

# Lint with flake8
flake8 src/ tests/

# Type-check with mypy
mypy src/
```

## uv vs pip (comparison)

| Action | uv | pip |
|--------|----|-----|
| Install package | `uv pip install pandas` | `pip install pandas` |
| Install requirements | `uv pip install -r requirements.txt` | `pip install -r requirements.txt` |
| Create venv | `uv venv` | `python -m venv venv` |
| List packages | `uv pip list` | `pip list` |
| Speed | ⚡ much faster | standard |

## Customize configuration

Edit `configs/config.yaml` to adjust Medallion paths and other options:

```yaml
paths:
  bronze: "data/bronze"
  silver: "data/silver"
  gold: "data/gold"
```

You can also configure:
- Export formats
- Logging level
- Validation rules

## Add your own data

The pipeline will automatically process your data through the Medallion layers:

1. Put CSV or Excel files under `data/raw/`
2. Ensure they contain the required columns (see `configs/schema.json`)
3. Run the pipeline: `python main.py data/raw/your_file.csv <entity>`

## Expected column layout

### Athletes
- id, name, surname, birthdate, gender, category, license

### Events
- event_id, name, date, location, type

### Performances
- athlete_id, event_id, discipline, mark, position, wind, valid

## Troubleshooting

### ModuleNotFoundError: No module named 'pyspark'
Solution:
```powershell
# Reinstall dependencies
uv sync

# Or manually
uv pip install pyspark==3.5.7
```

### Import errors
If you see import errors, make sure:
1. The venv is activated: `.venv\Scripts\activate`
2. Dependencies are installed: `uv sync` or `uv pip install -e ".[dev]"`
3. Running tests with: `uv run pytest` (not just `pytest`)

### Hadoop native library warnings (Windows)
Warnings like `WARN NativeCodeLoader: Unable to load native-hadoop library` are **harmless** on Windows for local development. Ignore them.

### PySpark 4.x compatibility
If you accidentally install PySpark 4.x on Windows, you'll see:
```
AttributeError: module 'socketserver' has no attribute 'UnixStreamServer'
```
Solution: downgrade to 3.5.x:
```powershell
uv pip install "pyspark>=3.5.0,<4.0.0"
```

### `uv` not found
Ensure `uv` is in your PATH. Restart PowerShell after installation.

### Data validation errors
Check logs in `logs/` for details about failing records and validation issues.

### Tests hang or timeout
Increase Spark timeout or reduce test data size. Check for unclosed Spark sessions.

## Additional resources
- [uv documentation](https://github.com/astral-sh/uv)
- [PySpark documentation](https://spark.apache.org/docs/latest/api/python/)
- [PySpark SQL functions](https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/functions.html)
- [Medallion Architecture](https://www.databricks.com/glossary/medallion-architecture)

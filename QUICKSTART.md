# Quickstart Guide - Athletics Pipeline

## 🏅 Medallion Architecture

This project follows the standard Medallion architecture used in industry:

- **🥉 Bronze**: Raw data as ingested
- **🥈 Silver**: Validated and cleaned data
- **🥇 Gold**: Transformed data ready for analysis

## Prerequisites
- Python 3.9 or higher
- `uv` (fast package/task runner)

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

### 1. Create a virtual environment
```powershell
# Create venv with uv
uv venv

# Activate the environment
.venv\Scripts\activate
```

### 2. Install dependencies
```powershell
# Install production dependencies
uv pip install -e .

# Also install development dependencies
uv pip install -e ".[dev]"
```

### 3. Configure environment variables
```powershell
# Copy the example file
Copy-Item .env.example .env

# Edit .env with your settings
notepad .env
```

### 4. Verify setup
```powershell
# Run tests
pytest

# See installed packages
uv pip list
```

## 2. Try the pipeline with sample data

### Process athletes
```powershell
python main.py data/sample/athletes_sample.csv athletes
```

### Process events
```powershell
python main.py data/sample/events_sample.csv events
```

### Process performances
```powershell
python main.py data/sample/performances_sample.csv performances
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

# Ingest to Bronze (raw)
df_bronze = ingest_data('data/sample/athletes_sample.csv', 'athletes')
print(df_bronze.head())
```

### Silver: validation (Bronze → Silver)
```python
from src.etl.validate import validate_data

# Validate and promote to Silver
df_silver, report = validate_data(df_bronze, 'athletes')
print(report)
```

### Gold: transformation (Silver → Gold)
```python
from src.etl.transform import transform_data

# Transform and promote to Gold
df_gold = transform_data(df_silver, 'athletes')
print(df_gold.head())
```

### Export: exporting from Gold
```python
from src.etl.export import export_data

# Export from Gold
exported = export_data(df_gold, 'athletes_final', formats=['csv', 'excel'])
print(exported)
```

## Run tests

```powershell
# All tests
pytest

# With coverage report
pytest --cov=src --cov-report=html

# Specific test
pytest tests/test_etl.py -v
```

## 6. Analysis with Jupyter

```powershell
# Open the example notebook
jupyter notebook notebooks/analysis_example.ipynb

# Or use JupyterLab
jupyter lab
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

### Import errors
If you see import errors, make sure:
1. The venv is activated: `.venv\Scripts\activate`
2. Dependencies are installed: `uv pip install -e ".[dev]"`

### `uv` not found
Ensure `uv` is in your PATH. Restart PowerShell after installation.

### Data validation errors
Check logs in `logs/` for details about failing records and validation issues.

### psycopg2 issues
If you have trouble installing `psycopg2-binary`, ensure you have Visual C++ Build Tools installed.

## Additional resources
- [uv documentation](https://github.com/astral-sh/uv)
- [Pandas documentation](https://pandas.pydata.org/)
- [Pydantic documentation](https://docs.pydantic.dev/)

# Athletics Data Pipeline

This project builds a data platform for athletics performance analysis, centralizing data from club rosters, sprint trials, ADR training data, and public RFEA rankings into a Medallion architecture.

The goal is to produce reliable, analysis-ready athlete datasets that can support coach-facing dashboards, performance tracking, and cross-source athlete matching.

## Main Design Decisions

- Use Bronze/Silver/Gold layers to separate raw ingestion, cleaned data, and analysis-ready outputs.
- Store analytical tables in Delta Lake to support schema evolution and reliable local table management.
- Model each data source as a flow with reusable source/sink connectors and composable ETL steps.
- Use normalized athlete aliases as the join key for cross-source identity resolution.
- Keep orchestration lightweight with Prefect deployments, mirroring production-style scheduled jobs while remaining easy to run in a local or self-hosted environment.
- Export curated Gold datasets as JSON so the dashboard can consume stable, profiled outputs.

The repository hosts pipelines for **athletes** (canonical roster + alias lookup), **sprint trials** (raw CSV drops), **ADR** (Firebase Firestore), **RFEA ranking** (ranking scrape/cache flow), **Chronojump** (SQLite extraction and jump analysis), and **export sync** (publishes profiled JSON exports to the bundled website assets).

## Medallion Layers

- **🥉 Bronze**: Raw data as ingested from sources, hash-tracked or date-partitioned.
- **🥈 Silver**: Cleaned, typed, deduplicated. Stored as Delta tables under `silver.<name>`.
- **🥇 Gold**: Enriched and analysis-ready. Stored as Delta tables under `gold.<name>`.

## Project Structure

```
athletics-pipeline/
├── configs/                # config.yaml (paths, export formats)
├── data/
│   ├── raw/                # drop zone (athletes/, sprint_trials/, adr/)
│   ├── bronze/             # hash-deduped, partitioned bronze
│   ├── warehouse/          # Delta tables (silver.* / gold.*)
│   ├── metastore/          # embedded Derby Hive metastore
│   └── export/             # optional JSON exports by profile
├── src/
│   ├── connectors/         # SourceConnector + SinkConnector ABCs and concrete impls
│   │   ├── sources/        # csv, excel, json, delta, rest_api, api, firebase
│   │   └── sinks/          # csv, excel, json, delta
│   ├── etl/                # Step ABC + generic Step library + RawFileIngestor
│   ├── orchestration/
│   │   ├── core/           # BaseFlow ABC + Dependant cascade + TaskWrapper
│   │   ├── ddl/            # catalog DDL: create databases, evolve schemas, reset
│   │   └── flows/
│   │       ├── athletes/            # AthletesFlow + ATHLETES_STEPS
│   │       ├── sprint_trials/       # SprintTrialsFlow + step queries
│   │       ├── adr/                 # AdrFlow + step queries (Firebase)
│   │       ├── rfea_ranking/        # RfeaRankingFlow + ranking scrape/cache steps
│   │       ├── chronojump/           # ChronojumpFlow + SQLite table manifest
│   │       └── export_sync/         # ExportSyncFlow for website data publishing
│   └── utils/              # config singleton (Spark + paths) + text normalization
├── tests/                  # pytest suite (Spark-backed)
├── notebooks/              # ad-hoc analysis
└── logs/                   # loguru output
```

## Pipelines

| Name | Source | Bronze layout | Silver/Gold |
|------|--------|---------------|-------------|
| `athletes` | `data/raw/athletes/athletes.csv` | `data/bronze/athletes/partition=YYYYMMDD/athletes.csv`, hash-tracked in `bronze.raw_ingestion_log` | `silver.athletes` (alias lookup, one row per `(athlete_id, alias_normalized)`), `gold.athletes` (canonical roster dim) |
| `sprint_trials` | CSVs in `data/raw/sprint_trials/` | `data/bronze/sprint_trials/partition=YYYYMMDD/<file>.csv`, hash-tracked in `bronze.raw_ingestion_log` | `silver.sprint_trials`, `gold.sprint_trials` (incl. `athlete_id` via `LookupStep`) |
| `adr` | Firebase Firestore (`adr-encoder` project) | `data/bronze/adr/<collection>/partition=YYYYMMDD/*.jsonl` | `silver.adr_<collection>`, `gold.adr_<collection>` (incl. `athlete_id` via `LookupStep`) |
| `rfea-ranking` | RFEA ranking web endpoints | `data/bronze/rfea_ranking/` JSON artifacts + `data/bronze/rfea_ranking_state/` state artifacts | `silver.rfea_ranking`, `gold.rfea_ranking` |
| `chronojump` | Chronojump SQLite database (`2.46+`) | Append-only `bronze.chronojump_<source_table>` Delta tables + `data/bronze/chronojump_state/` control state | Jump-focused `silver.chronojump_*` |
| `jump-results` | ADR and Chronojump Silver jump measurements | Existing source-specific Silver tables | Canonical one-physical-jump-per-row `gold.jump_results` |
| `jumps` | ADR and Chronojump jump sources | Runs both source-specific Bronze/Silver flows when dependencies are enabled | Regenerates `gold.jump_types` and `gold.jump_results` |
| `export-sync` | Configured export profile path | N/A | Copies selected profiled exports into `website/data/` |

`gold.jump_results` is the canonical jump-analysis contract. It unifies jump
types, units, RSI, identifiers, and lineage across ADR and Chronojump. The
source-specific Gold jump tables are retired in favor of this canonical table.

`AthletesFlow.dependants` declares that a successful silver-layer rebuild triggers gold-only re-runs of `SprintTrialsFlow` and `AdrFlow`, so their `LookupStep`s pick up new aliases automatically.

The ADR connector uses the public Firebase client configuration exposed by the vendor application and authenticates only with user-provided credentials. No private credentials, tokens, or protected data are committed to this repository.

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
# Create a virtual environment and install project dependencies
uv sync

# Or manually:
uv venv
.venv\Scripts\activate
uv pip install -e .
```

### 3. Configure environment variables (optional)
```powershell
Copy-Item .env.example .env
notepad .env
```

## Usage

Run commands from the repository root so `configs/config.yaml`, local data folders, and the embedded Spark warehouse resolve correctly. The primary entry point is:

```powershell
uv run python -m src.orchestration.flows <flow-name>
```

Each registered `BaseFlow` subclass becomes a subcommand.

## Local Prefect Orchestration

The repository supports local Prefect Server deployments for manual orchestration and run tracking. Prefect Cloud is not required.

```powershell
uv run prefect server start
uv run prefect work-pool create athletics-local --type process
uv run prefect worker start --pool athletics-local
uv run prefect deploy --all
uv run prefect deployment run athletes/local
```

Deployments are named by flow and environment:

```text
athletes/local
sprint-trials/local
adr/local
rfea-ranking/local
chronojump/local-incremental
chronojump/local-full
export-sync/local
schema-evolution/local
```

ETL schedules are defined but paused by default. `schema-evolution/local` is
manual-only and defaults to `dry_run=true`; set it to `false` after reviewing
the planned changes.

Useful environment variables:

```text
PREFECT_API_URL=http://127.0.0.1:4200/api
ATHLETICS_ENV=local
ATHLETICS_WORK_POOL=athletics-local
ATHLETICS_EXPORT_PROFILE=real
ADR_USER=...
ADR_PASSWORD=...
```

Normal Prefect deployments default exports to `real` so static sample exports are not overwritten. Use `export-sync/local` only when you explicitly want to publish generated exports to the website data directory.

Prefect deployments are defined in `prefect.yaml`: each deployment points to reusable flow code, sets parameters, targets a local process work pool, and can carry a paused schedule for manual activation.

### Athletes
```powershell
# Drop the roster CSV at data/raw/athletes/athletes.csv (header includes `aliases`, pipe-separated), then:
uv run python -m src.orchestration.flows athletes                                # all layers + cascade
uv run python -m src.orchestration.flows athletes --layer bronze                 # only ingest
uv run python -m src.orchestration.flows athletes --layer silver gold            # rebuild silver+gold (also fires cascade after silver)
```
A successful silver run automatically triggers `sprint-trials --layer gold` and `adr --layer gold` so their `LookupStep` joins refresh against the latest aliases.

### Sprint trials
```powershell
# Drop CSVs into data/raw/sprint_trials/, then:
uv run python -m src.orchestration.flows sprint-trials                                    # all layers
uv run python -m src.orchestration.flows sprint-trials --layer bronze                     # only ingest
uv run python -m src.orchestration.flows sprint-trials --layer silver gold --date 20251117
uv run python -m src.orchestration.flows sprint-trials --export                           # writes JSON to configured export profile path
```
`--export` writes JSON to the active export profile path configured in `configs/config.yaml` under `exports.<profile>`. The selected profile comes from `export_profile` unless a flow/deployment passes `export_profile` explicitly.

### ADR (Firebase)
```powershell
# Set ADR_USER / ADR_PASSWORD in .env first.
uv run python -m src.orchestration.flows adr
uv run python -m src.orchestration.flows adr --collections encoder_sessions
uv run python -m src.orchestration.flows adr --layer silver gold --date 20260101
```

### RFEA ranking
```powershell
uv run python -m src.orchestration.flows rfea-ranking --mode full
uv run python -m src.orchestration.flows rfea-ranking --mode season --season 2025
uv run python -m src.orchestration.flows rfea-ranking --mode delta --season 2025
```

### Chronojump SQLite

Configure `chronojump.source_path` in `configs/config.yaml`, then choose how the source is read. Relative paths are resolved from the repository root, so `data/chronojump/chronojump.db` means `C:/vila_atletismo/athletics-pipeline/data/chronojump/chronojump.db` in this workspace. It should point to `chronojump.db`, not to `chronojump_running`.

- `snapshot_file`: reads a database copy supplied by the user.
- `live_snapshot`: uses SQLite backup facilities to take a consistent temporary snapshot of an operational database before extraction.

```bash
uv run python -m src.orchestration.flows chronojump --inspect-metadata
uv run python -m src.orchestration.flows chronojump --mode full
uv run python -m src.orchestration.flows chronojump --mode incremental
uv run python -m src.orchestration.flows chronojump --mode full --source-path "C:/data/chronojump.db" --source-strategy snapshot_file
```

`--inspect-metadata` uses the configured source by default and prints a read-only JSON report of available tables, columns, row counts, incremental-key coverage, and aggregate force-sensor file-reference counts. It does not expose row values or write Bronze, Silver, Gold, or checkpoint state.

`full` appends a complete relational source snapshot and is required before curated layers are built. `incremental` appends newly keyed records since the last successful extraction. Because Chronojump does not expose a dependable modification timestamp for all tables, edits and deletions become authoritative through later `full` loads.

The initial compatibility baseline is Chronojump database version `2.46`. The flow extracts declared persisted SQLite tables that are present and capability-gates later tables; for example, `fourPlatforms` was added after `2.46`. V1 curates populated jump and reactive-jump results. Force-sensor tables can still be captured in Bronze when present, but no force-sensor analytical outputs are produced until a populated source is available for validation.

### Export sync
```powershell
# Step 1: export a flow to the configured profile path
uv run python -m src.orchestration.flows athletes --layer gold --export
uv run python -m src.orchestration.flows sprint-trials --layer gold --export
uv run python -m src.orchestration.flows adr --layer gold --export

# Step 2: publish one export profile to the website
uv run python -m src.orchestration.flows export-sync --profile sample
uv run python -m src.orchestration.flows export-sync --profile real
```

`--profile` is only used by `export-sync`. ETL `--export` uses the active export profile path from `configs/config.yaml`.

If sync fails because exports are missing, run the ETL export step first.

### Local website

The bundled dashboard is a static site served from `website/`. Start it from the repository root:

```powershell
uv run python -m http.server 8000 --directory website
```

Then open:

```text
http://127.0.0.1:8000/Athletics%20Dashboard.html
```

If `uv` is not available in the current shell but the project virtual environment already exists, use:

```powershell
.\.venv\Scripts\python.exe -m http.server 8000 --directory website
```

After frontend changes, hard-refresh the browser with `Ctrl + F5` so cached JSX files are reloaded.

### Catalog DDL
```powershell
uv run python -m src.orchestration.ddl              # create silver / gold databases
uv run python -m src.orchestration.ddl --evolution --dry-run  # preview planned ALTERs
uv run python -m src.orchestration.ddl --evolution            # apply schema evolution
uv run python -m src.orchestration.ddl --reset      # drop all silver/gold tables (keeps databases)
```

Schema evolution uses a strict-safety strategy:
- auto-mode applies additive `ADD COLUMNS` only
- rename/property/type-cast operations are explicit via `MANUAL_CHANGES`
- type casts reject unconvertible values before mutating the table

See the full operational guide: `docs/ddl-evolution-guide.md`.

Common migration scenarios:

| Scenario | What to do |
|----------|------------|
| Add a column | Update `tables.py` → run `--evolution --dry-run` → run `--evolution` |
| Rename a column | Update `tables.py` + add `rename_column` in `MANUAL_CHANGES` → dry-run → apply |
| Full table reset | Run `--reset` (drops all silver/gold tables, keeps databases) |

### Invoke a flow programmatically
```python
from src.orchestration.flows.athletes.etl import AthletesFlow

flow = AthletesFlow()
result = flow(layers=["silver", "gold"])   # also triggers the dependant cascade after silver
result["gold"].show(5, truncate=False)
```

### Configuration
`configs/config.yaml` controls local storage paths, the default export profile, export
destinations, and flow-specific runtime options such as RFEA filter reuse.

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

 - **Dependencies**: tests use `pyspark` (3.5.x) and `openpyxl` for Excel-related tests. Follow the installation section first so the runtime dependencies are available.

 - **Notes**: connector tests avoid writing files to `data/bronze/` by passing `write_to_bronze=False`. On Windows, PySpark may show Hadoop native library warnings - these can be safely ignored for local development.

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

## License

MIT. See `LICENSE`.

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
                        │  RawFileIngestor / FirebaseConnector
                        ▼
        ┌──────────────────────────────────┐
        │  data/bronze/<source>/           │
        │   partition=YYYYMMDD/...         │
        └───────────────┬──────────────────┘
                        │
                  [SILVER STEPS]
                        │  Step ABC: Cast / Rename / Explode(Array) / SplitArray / Unpivot / Derive / Aggregate
                        ▼
        ┌──────────────────────────────────┐
        │  silver.<name>  (Delta)          │
        │  → data/warehouse/silver/...     │
        └───────────────┬──────────────────┘
                        │
                   [GOLD STEPS]
                        │  + LookupStep against silver.athletes for athlete_id
                        ▼
        ┌──────────────────────────────────┐
        │  gold.<name>  (Delta)            │
        │  → data/warehouse/gold/...       │
        └───────────────┬──────────────────┘
                        │
                   [optional EXPORT]
                        ▼
              data/export/<profile>/<name>.json
```

Main components
- `configs/config.yaml`: storage paths, default export profile, export destinations, and flow options.
- `data/`: `raw/` (drop zone, gitignored), `bronze/` (partitioned ingest), `warehouse/` (Delta tables), `metastore/` (Derby), `export/` (profiled JSON exports).
- `src/connectors/`: source + sink connectors with ABCs in `sources/base.py` and `sinks/base.py`.
- `src/etl/`: `Step` ABC (`base.py`), generic Step library (`steps.py` — includes `LookupStep`, `ExplodeArrayStep`, `UnpivotStep`), and `RawFileIngestor` for hash-deduplicated date-partitioned ingest.
- `src/orchestration/core/base_flow.py`: `BaseFlow` ABC, `Dependant` cascade declaration, `TaskWrapper`.
- `src/orchestration/flows/`: `athletes/`, `sprint_trials/`, `adr/`, `rfea_ranking/`, and `export_sync/`. The package `__init__.py` is also the CLI entry point and registers every public flow.
- `src/orchestration/ddl/`: catalog DDL (`__main__.py` dispatches `silver.py` + `gold.py`, `--evolution`, or `--reset`).
- `src/utils/config.py`: `AppConfig` singleton (Spark session, paths, Hive metastore, Delta extensions).
- `src/utils/text.py`: `normalize_name` — lowercase / strip accents / collapse whitespace, the join key used by `LookupStep` and the alias-explosion in `AthletesFlow`.
- `pyproject.toml`: dependencies and local console script metadata. Current docs assume repo-root execution rather than installing the wheel as a standalone app.

Logs and observability
- Directory: `logs/` (`.gitkeep` is committed; actual log files are gitignored).
- Configure loguru rotation/retention for production, e.g. `logger.add('logs/app.log', rotation='10 MB', retention='7 days')`.

Where to look to modify behavior
- Athletes flow + alias explosion: `src/orchestration/flows/athletes/etl.py` + `queries.py`
- Sprint trials flow: `src/orchestration/flows/sprint_trials/etl.py` + `queries.py`
- ADR flow: `src/orchestration/flows/adr/etl.py` + `queries.py`
- Cascade behavior between flows: `src/orchestration/core/base_flow.py` (`Dependant`, `BaseFlow.__call__`) and each flow's `dependants` attribute
- Generic step implementations (incl. `LookupStep`): `src/etl/steps.py`
- Name normalization (`normalize_name`): `src/utils/text.py`
- Spark / Delta / Hive bootstrap: `src/utils/config.py`

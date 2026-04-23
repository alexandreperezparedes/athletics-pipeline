# Athletics Pipeline — Structural Audit

Generated: 2026-04-23

---

## Section 1 — Structural Inconsistencies

### 1.1 Dual import try/except pattern applied unevenly

`raw_ingestor.py`, both flow `etl.py` files, `queries.py` files, `core/builder.py` — all use try/except
relative/absolute import fallback. `src/etl/ingest.py`, `validate.py`, `transform.py`, `export.py` — plain
relative imports only. Boundary is undocumented. `ingest.py` has `__main__` but only relative imports →
`python -m src.etl.ingest` fails outside the installed package.

### 1.2 `_bronze_dir()` duplicated in both flow files

`adr/etl.py:54` and `sprint_trials/etl.py:124` define identical one-liners calling
`load_config("configs/config.yaml")["paths"]["bronze"]`. No shared utility.

### 1.3 Bronze metadata stamping has 3 different mechanisms

- `DataIngestor.ingest_with_connector()` stamps `_layer`/`_ingest_timestamp` as Spark columns
- `_adr_bronze()` stamps as Python dict keys before any DataFrame exists
- `RawFileIngestor` stamps nothing at all

No single enforced Bronze contract.

### 1.4 Silver/Gold metadata stamping bypassed in both flow files

`DataValidator.run()` and `DataTransformer.run()` add the `_layer`/`_validated_at`/`_transformed_at`
columns. Both `adr/etl.py` and `sprint_trials/etl.py` bypass these classes entirely and stamp the
same metadata inline in their own `_silver()` and `_gold()` functions, duplicating the logic.

### 1.5 `config_path` constructor param is vestigial in two of three ETL classes

`DataValidator` (`validate.py:22`) and `DataTransformer` (`transform.py:19`) accept
`config_path: str = "configs/config.yaml"` but never use it. Only `DataIngestor` uses it.
Misleading API surface.

### 1.6 `DataValidator`/`DataTransformer` inherit `Step`; `DataIngestor`/`DataExporter` do not

Four ETL-stage classes follow two different patterns with no documented reason.

---

## Section 2 — Responsibility / Layer Violations

### 2.1 `DataIngestor.ingest_with_connector()` persists to Bronze

`ingest.py:133-139`: `write_to_bronze=True` is the default. Persistence side-effect inside an ingest
class. Callers must know to pass `False` to suppress it in tests or composable pipelines.

### 2.2 `main.py:73` — live crash

```python
df_silver, validation_report = validate_data(df_bronze, entity_type)
```

`validate_data()` returns a single `DataFrame`, not a tuple. The installed `athletics-pipeline` CLI
entry point (`pyproject.toml:46`) maps to `main:main` → crashes on every invocation. The flows
module's `_run_pipeline()` calls `validate_data` correctly; `main.py` does not.

### 2.3 `_sprint_trials_silver()` does format normalisation — transformation, not validation

`sprint_trials/etl.py:150-160`: V1/V2 detection, regex parsing, schema union, deduplication. This
is transformation work in the silver layer. Silver's job is schema enforcement and quality checks,
not format merging.

### 2.4 Both pipeline functions inline export via `JSONSink().run()`

`adr/etl.py:174-178` and `sprint_trials/etl.py:215-219` call `JSONSink().run()` directly inside
the pipeline function. Export/persistence is not delegated to `DataExporter` or a sink step.

### 2.5 DDL modules execute Spark SQL at import time

`src/orchestration/ddl/schemas.py`, `silver.py`, `gold.py`: module-level `spark.sql("CREATE DATABASE
IF NOT EXISTS ...")` runs on import. Importing any of these without a live Spark session fails.

---

## Section 3 — Naming / Convention Drift

| Inconsistency | Location |
|---|---|
| `JsonConnector` vs `CSVConnector` / `JSONSink` (case mismatch) | `connectors/sources/json.py` |
| `_run_pipeline` vs `_adr_pipeline` vs `run_pipeline` — 3 naming styles for same concept | `__init__.py`, `main.py`, `adr/etl.py` |
| `_normalize_v1_format` / `_normalize_v2_format` break the `_<domain>_<layer>` convention | `sprint_trials/etl.py` |
| `configs/schema.json` uses singular keys (`athlete`, `event`) but runtime uses plural (`athletes`) | `utils/schema.py`, all ETL `run()` methods |
| Module-level `_t_bronze`, `_t_silver`, `_t_gold` task wrappers live at module scope in both flow files | `adr/etl.py`, `sprint_trials/etl.py` |

---

## Section 4 — Dead / Orphaned Code

| Dead code | Location | Note |
|---|---|---|
| `SchemaValidator` + all of `utils/schema.py` | `src/utils/schema.py` | Zero imports in entire project |
| 6 of 8 functions in `utils/io.py` | `load_json`, `save_json`, `load_csv`, `save_csv`, `load_excel`, `save_excel`, `list_files` | Pre-Spark Pandas leftovers |
| `AggregateStep` / `AggSpec` | `steps.py:172` | Defined + tested, no flow uses it |
| `DataIngestor.ingest_csv()` / `.ingest_excel()` | `ingest.py:30,44` | Thin wrappers; nothing calls them directly |
| `ddl/schemas.py` | `src/orchestration/ddl/` | `__main__.py` never imports or calls it; duplicates `silver.py`+`gold.py` combined |
| `sqlalchemy`, `psycopg2-binary`, `pydantic`, `itables` | `pyproject.toml` | Zero imports anywhere in `src/` |

---

## Section 5 — Missing Patterns

### 5.1 `sprint_trials` has no registered CLI subcommand in the unified entry point

`__init__.py` exposes `run`, `prefect`, and `adr` subcommands. No `sprint-trials` subcommand.
The sprint_trials flow is only reachable via `python -m src.orchestration.flows.sprint_trials.etl`.
Both flows have full `argparse` setups in their own `__main__` blocks — but only ADR is wired
into the unified CLI.

### 5.2 ADR flow has zero tests

No test covers `_adr_bronze`, `_adr_silver`, `_adr_gold`, `_adr_pipeline`, `FirebaseConnector`,
`DeltaConnector`, `APIConnector`, or `adr/queries.py` step definitions.

### 5.3 `encoder_sessions["gold"]` and `jumping_sessions["gold"]` are empty lists

`adr/queries.py:88,98`: two collections have `"gold": []`. Indistinguishable from "not yet
implemented" vs "intentional passthrough." No comment or sentinel marks the intent.

### 5.4 `DeltaSink` hardcodes warehouse path via `parents[4]`

`connectors/sinks/delta.py:7`:
```python
_WAREHOUSE_DIR = (Path(__file__).resolve().parents[4] / "data" / "warehouse").as_posix()
```
Fragile — depends on the file being exactly 4 levels from the project root. Duplicates a
computation already in `AppConfig`. All other sinks receive their destination as a parameter.

### 5.5 `CSVConnector` and `JsonConnector` handle partitioned directories differently — undocumented

`CSVConnector` manually lists files and unions them with `allowMissingColumns=True` (needed for
V1/V2 mixed formats). `JsonConnector` calls `spark.read.json(path)` and lets Spark handle the
directory. The difference is justified but undocumented.

---

## Section 6 — Prioritised Improvements

| Priority | Fix | Effort |
|---|---|---|
| **P1** | Fix `main.py:73` tuple unpack crash — `df_silver = validate_data(...)` | 1 line |
| **P2** | Register `sprint_trials` subcommand in `__init__.py` unified CLI | Small |
| **P3** | Single Bronze metadata stamping contract across all three ingest paths | Medium |
| **P4** | Delete `main.py` or delegate to `_run_pipeline()` — remove the parallel implementation | Small |
| **P5** | Delete `utils/schema.py` + 6 dead Pandas I/O functions from `utils/io.py` | Small |
| **P6** | Remove 4 unused deps from `pyproject.toml` (`sqlalchemy`, `psycopg2-binary`, `pydantic`, `itables`) | 1 line each |
| **P7** | Extract `_bronze_dir()` to `AppConfig` or a shared utility | Small |
| **P8** | Rename `JsonConnector` → `JSONConnector` to match `JSONSink` | Small |
| **P9** | Mark `encoder_sessions`/`jumping_sessions` gold intent explicitly | Comment |
| **P10** | Replace `DeltaSink` `parents[4]` with `config` lookup | Small |

---

## What is clean

- `src/etl/base.py` — minimal, correct ABC
- `src/etl/steps.py` — clean generic step implementations, well-typed, composable
- Connector ABC hierarchy (`sources/base.py`, `sinks/base.py`)
- `src/orchestration/core/builder.py` — Prefect-conditional wrapping is well-isolated
- Both `queries.py` step registries — clear, readable, easy to extend
- `src/utils/config.py` — `AppConfig` singleton is correct, Spark session management solid
- `tests/test_steps.py`, `tests/test_raw_ingestor.py`, `tests/test_sprint_trials_etl.py` — thorough

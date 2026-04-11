# Orchestration (Prefect) — Minimal example

This directory contains a minimal example to run the ETL pipeline from code and, if you have `prefect` installed, to wrap it as a Prefect flow.

Quick run (without Prefect):

```powershell
# Run with uv (ensures correct environment with PySpark)
uv run python -m src.orchestration.flows run --entity athletes
```

This executes the functions `ingest -> validate -> transform -> export` using the files in `data/sample/*`.

If you want to run with Prefect installed (Prefect 3.x):

1. Install Prefect in your environment: `uv pip install prefect`
2. Run:

```powershell
uv run python -m src.orchestration.flows prefect --entity athletes
```

Notes:
- The script detects if `prefect` is available and uses `@task`/`@flow` decorators to run on the Prefect runtime when possible.
- For quick tests without external dependencies, use the `run` mode.

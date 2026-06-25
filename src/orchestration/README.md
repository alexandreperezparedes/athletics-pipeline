# Orchestration

CLI entry point + `BaseFlow`-based registry. Each flow under `flows/` subclasses `BaseFlow`, declares a `name`, an `add_subparser` hook, and a `run(layers=..., date=..., ...)` method. `flows/__init__.py` discovers every registered subclass and wires it as a CLI subcommand.

Quick run:

```powershell
uv run python -m src.orchestration.flows athletes
uv run python -m src.orchestration.flows sprint-trials --layer silver gold --date 20251117
uv run python -m src.orchestration.flows adr --collections encoder_sessions
uv run python -m src.orchestration.flows rfea-ranking --mode season --season 2025
uv run python -m src.orchestration.flows chronojump --mode full
uv run python -m src.orchestration.flows chronojump --mode incremental
uv run python -m src.orchestration.flows chronojump --inspect-metadata
uv run python -m src.orchestration.flows export-sync --profile sample
```

Catalog DDL:

```powershell
uv run python -m src.orchestration.ddl              # create silver/gold databases
uv run python -m src.orchestration.ddl --evolution  # apply additive ALTERs
uv run python -m src.orchestration.ddl --reset      # drop all silver/gold tables
```

Cascade: `BaseFlow.dependants` is a list of `Dependant(factory, triggered_by_layer, layers_to_run)` entries. After the originating flow finishes its `triggered_by_layer`, each dependant's listed layers are invoked. `AthletesFlow` uses this so a `silver.athletes` rebuild fans out to `gold` re-runs of `SprintTrialsFlow` and `AdrFlow`.

Prefect: when `prefect` is importable, `BaseFlow.make_task` and the surrounding wrapper apply `@task`/`@flow` decorators automatically. Without Prefect, calls execute synchronously through `_ImmediateFuture`. Chronojump exposes separate paused `full` and `incremental` deployments so authoritative snapshots and routine append loads can be scheduled independently.

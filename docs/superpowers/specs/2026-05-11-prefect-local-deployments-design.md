# Prefect Local Deployments Design

## Goal

Deepen the project's Prefect integration so the pipeline has clear deployments, execution tracking, task visibility, and schedules.

The target operating model is local Prefect Server, local process worker, manual execution from the Prefect UI/CLI, and schedules defined but paused. The same deployment should hold both manual and future scheduled run history.

## Current State

The project already has a useful orchestration abstraction:

- `BaseFlow` wraps each flow's `run()` with Prefect `@flow` when Prefect is importable.
- `BaseFlow.make_task()` wraps layer functions with Prefect `@task`.
- Flows expose layer tasks such as `athletes_bronze`, `athletes_silver`, and `athletes_gold`.
- The pipeline can run without Prefect because wrappers fall back to plain Python calls.

The integration is still shallow:

- There is no `prefect.yaml` or deployment definition.
- The main CLI calls `self.run(...)` instead of `self(...)`, so it bypasses the Prefect flow wrapper and `BaseFlow.__call__()` cascade path.
- There are no work-pool docs, deployment docs, paused schedules, artifacts, or environment-driven deployment settings.
- Some same-run silver-to-gold paths pass Spark DataFrames in memory instead of reading the persisted silver table.

## Non-Goals

- No Prefect Cloud requirement.
- No production server requirement.
- No separate manual and scheduled deployments for the same flow.
- No per-query-step Prefect tasks.
- No rewrite of the medallion transformation logic.
- No full sample-data lifecycle. Sample exports remain protected demo/static data.

## Architecture

Standardize runtime execution around `BaseFlow.__call__()` as the single operator-facing execution contract.

Multiple trigger surfaces are useful and should remain possible:

- project CLI
- direct module execution
- Prefect UI
- Prefect CLI

However, all of them should call the same runtime path. This avoids behavior drift where one trigger uses Prefect wrappers and dependency cascade while another bypasses them.

`run()` remains the implementation hook used by `BaseFlow`; it should not be the normal operator entrypoint.

Add a stable Prefect deployment entrypoint module, for example `src/orchestration/prefect_deployments.py`.

Each entrypoint represents one business pipeline:

- `athletes(...)`
- `sprint_trials(...)`
- `adr(...)`
- `rfea_ranking(...)`
- `export_sync(...)`

Each entrypoint must call the flow instance as a callable, not call `.run()` directly:

```python
return AthletesFlow()(layers=layers, date=date, export=export, ...)
```

CLI handlers and direct module `__main__` blocks should also call the flow instance as a callable. This preserves the existing `BaseFlow` abstraction while ensuring each trigger surface follows the same cascade, logging, and task-wrapper behavior.

## Deployments

Create one deployment per flow and environment in `prefect.yaml`. The deployment name should come from the environment name, defaulting to `local`:

- `athletes/local`
- `sprint-trials/local`
- `adr/local`
- `rfea-ranking/local`
- `export-sync/local`

There should be no separate `manual` and `scheduled` deployments. Manual runs and future scheduled runs use the same deployment history.

The deployment name should be configurable with an environment variable such as `ATHLETICS_ENV`. This keeps the same code and `prefect.yaml` portable across environments. For example, a future `ATHLETICS_ENV=pro` deployment would produce `adr/pro` without changing flow code.

The deployments should target a local process work pool. The work pool name should be configurable with an environment variable, defaulting to `athletics-local`.

Example local commands to support in docs:

```powershell
uv run prefect server start
uv run prefect work-pool create athletics-local --type process
uv run prefect worker start --pool athletics-local
uv run prefect deploy --all
uv run prefect deployment run athletes/local
```

The exact Prefect 3 `prefect.yaml` schedule syntax should be verified during implementation against the installed Prefect version.

## Schedules

Schedules should exist but be inactive/paused by default.

Default cadence:

- `athletes/local`: daily, paused
- `sprint-trials/local`: daily, paused
- `adr/local`: daily, paused
- `rfea-ranking/local`: weekly, paused
- `export-sync/local`: daily, paused

The goal is to have production orchestration but paused so far.

When automation is wanted later, the user can resume schedules from the Prefect UI or CLI without changing deployment identity or losing unified history.

## Task Boundaries

Keep one Prefect flow per pipeline and layer-level Prefect tasks inside each flow.

Preferred task contract:

- Bronze task writes bronze files and returns file/path metadata.
- Silver task reads bronze, writes the silver table, and returns metadata.
- Gold task reads the persisted silver table, writes the gold table, and returns metadata.
- Export task reads the persisted gold table, writes JSON, and returns export metadata.

Avoid passing Spark DataFrames between Prefect tasks where possible. DataFrames work in a local process, but persisted table boundaries are more durable and closer to Databricks-style task contracts.

Expected flow shape:

```text
pipeline flow
  bronze task -> writes bronze
  silver task -> reads bronze, writes silver
  gold task   -> reads silver table, writes gold
  export task -> reads gold table, writes export JSON when enabled
  summary/artifact task -> publishes run metadata when enabled
```

Do not make every declarative `Step` a Prefect task. Those are transformation internals and should remain inside the silver/gold task unless there is a clear operational reason to split them.

## Current Flow Adjustments

`AthletesFlow`:

- Silver already reads bronze and writes `silver.athletes`.
- Gold currently reads bronze again and writes `gold.athletes`. This can remain if the gold dimension logically derives from the raw roster, but the run summary should make that explicit.
- Export should become an explicit task when `export=True`.

`SprintTrialsFlow`:

- Silver reads bronze and writes `silver.sprint_trials`.
- Gold should always read `silver.sprint_trials` instead of receiving the same-run silver DataFrame.
- Export should read `gold.sprint_trials`.

`AdrFlow`:

- Silver reads bronze and writes `silver.adr_<collection>`.
- Gold should always read `silver.adr_<collection>` instead of receiving the same-run silver DataFrame.
- Export should read `gold.adr_<collection>`.

`RfeaRankingFlow`:

- Silver reads bronze and writes `silver.rfea_ranking`.
- Gold should always read `silver.rfea_ranking` instead of receiving the same-run silver DataFrame.
- Weekly paused schedule is the default.
- Existing resume/reuse-filter parameters remain deployment parameters.

`ExportSyncFlow`:

- Keep as its own flow/deployment.
- It should sync generated real exports to the website data directory when explicitly run.

## Metrics And Artifacts

Row counts can be expensive in Spark because `count()` triggers an action. The integration should avoid adding unnecessary counts blindly.

Add an `emit_metrics` parameter:

- `emit_metrics=True` for local tracked runs by default.
- `emit_metrics=False` can be used in heavier environments.

When metrics are enabled, publish Prefect artifacts such as:

- selected layers
- source paths or tables
- destination tables
- row counts where already computed or intentionally requested
- export paths
- skipped collections or skipped exports
- empty-layer warnings

If a task already computes a count for logging or validation, reuse that value. Do not count the same DataFrame again only for the artifact.

## Export Strategy

The current `export_profile` controls where generated JSON exports are written:

- `sample`: `data/export/sample`
- `real`: `data/export/real`

For Prefect deployments, default export target should be `real`. Sample exports are treated as static demo/fixture data and should not be overwritten by normal orchestrated runs.

Use a shared export implementation with meaningful Prefect task wrappers per flow. For example:

- shared helper: export a catalog table to canonical JSON
- task wrapper: `athletes_export`
- task wrapper: `sprint_trials_export`
- task wrapper: `adr_export_collection`
- task wrapper: `rfea_ranking_export`

This keeps code reuse high while preserving clear task names in the Prefect UI.

## Environment Parameterization

Deployment/runtime behavior should be portable through environment variables so the same code could run in another environment with minimal changes.

Recommended variables:

```text
PREFECT_API_URL=http://127.0.0.1:4200/api
ATHLETICS_ENV=local
ATHLETICS_WORK_POOL=athletics-local
ATHLETICS_EXPORT_PROFILE=real
ADR_USER=...
ADR_PASSWORD=...
```

Path settings can continue to live in `configs/config.yaml`. If needed, implementation can add environment overrides for selected config values, but this design does not require a full config-system rewrite.

## Failure Handling

Task retries should be added where failures are likely external or transient:

- ADR Firebase ingest
- RFEA HTTP crawl
- export/sync file operations if safe

Spark transformation tasks should avoid aggressive retries unless the failure is likely transient. Delta writes should not be blindly retried if schema drift or data contract errors are detected.

Failures should be visible in Prefect task logs and artifacts. Unmatched athlete aliases should continue to land as `NULL` rather than failing the run, but summary artifacts should make this type of data-quality issue visible when practical.

## Documentation

Add or update docs with:

- local Prefect setup
- work pool and worker startup
- deployment command
- manual run command
- paused schedule behavior
- environment variables
- export profile protection rule
- how this maps to a Databricks DAB mental model

## Success Criteria

- `prefect.yaml` deploys all five flows locally.
- Prefect UI shows one deployment per flow with paused schedule.
- Deployment names use the environment name, defaulting to `/local`.
- Manual runs work from Prefect UI/CLI.
- Manual and future scheduled runs share the same deployment history.
- CLI, direct module execution, and Prefect deployments use `BaseFlow.__call__()` as the same runtime path.
- Flow runs show layer-level task runs, not one opaque task.
- Gold tasks for sprint trials, ADR, and RFEA read persisted silver tables.
- Export tasks read persisted gold tables and default to `real` export profile.
- Sample export data is not overwritten by normal Prefect deployments.
- Docs allow setup on a fresh local machine with only env/config changes.

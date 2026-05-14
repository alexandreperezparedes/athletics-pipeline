# Prefect Local Deployments Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add local Prefect deployments for all pipeline flows while keeping CLI, module, and Prefect runs on the same `BaseFlow.__call__()` runtime path.

**Architecture:** Keep the existing `BaseFlow` abstraction. Add a thin Prefect deployment entrypoint module, environment-driven deployment settings, explicit export tasks, optional Prefect artifacts, and persisted silver-to-gold task boundaries for sprint trials, ADR, and RFEA. Avoid per-query-step Prefect tasks.

**Tech Stack:** Python 3.9+, PySpark 3.5.x, Delta Lake, Prefect 3.x, pytest, uv.

---

## File Structure

- Create `src/orchestration/prefect_deployments.py`: thin functions used by Prefect deployments; each function instantiates the matching flow and calls it as a callable.
- Create `src/orchestration/core/runtime.py`: small runtime helpers for env-driven deployment/export defaults and optional Prefect artifact publication.
- Create `prefect.yaml`: five local process-pool deployments with paused schedules and env-var based names.
- Modify `src/orchestration/core/base_flow.py`: support explicit export profiles and optional artifacts without forcing Prefect as a runtime dependency.
- Modify `src/orchestration/flows/__init__.py`: CLI dispatch remains unchanged externally but handlers must call flow callables.
- Modify `src/orchestration/flows/athletes/etl.py`: CLI handler calls `self(...)`; export runs through named task; add `emit_metrics`/`export_profile` parameters.
- Modify `src/orchestration/flows/sprint_trials/etl.py`: gold reads `silver.sprint_trials`; export runs through named task; add `emit_metrics`/`export_profile` parameters.
- Modify `src/orchestration/flows/adr/etl.py`: gold reads `silver.adr_<collection>`; export runs through named task; add `emit_metrics`/`export_profile` parameters.
- Modify `src/orchestration/flows/rfea_ranking/etl.py`: gold reads `silver.rfea_ranking`; export runs through named task; add `emit_metrics`/`export_profile` parameters.
- Modify `src/orchestration/flows/export_sync/etl.py`: CLI handler calls `self(...)`; default deployment profile is `real`; add optional artifact.
- Modify `README.md`: document local Prefect server, work pool, worker, deploy, manual run, paused schedules, env vars, and sample-export protection.
- Modify tests in `tests/`: add focused unit tests for runtime path, persisted table reads, export profile override, deployment entrypoints, and `prefect.yaml` contents.

---

### Task 1: Runtime Helpers

**Files:**
- Create: `src/orchestration/core/runtime.py`
- Test: `tests/test_prefect_runtime.py`

- [ ] **Step 1: Write tests for env defaults and artifact no-op behavior**

Create `tests/test_prefect_runtime.py`:

```python
import importlib


def test_deployment_env_defaults(monkeypatch):
    monkeypatch.delenv("ATHLETICS_ENV", raising=False)
    monkeypatch.delenv("ATHLETICS_WORK_POOL", raising=False)
    monkeypatch.delenv("ATHLETICS_EXPORT_PROFILE", raising=False)

    from src.orchestration.core import runtime

    assert runtime.deployment_env() == "local"
    assert runtime.work_pool_name() == "athletics-local"
    assert runtime.deployment_export_profile() == "real"


def test_deployment_env_overrides(monkeypatch):
    monkeypatch.setenv("ATHLETICS_ENV", "pro")
    monkeypatch.setenv("ATHLETICS_WORK_POOL", "athletics-pro")
    monkeypatch.setenv("ATHLETICS_EXPORT_PROFILE", "real")

    from src.orchestration.core import runtime

    assert runtime.deployment_env() == "pro"
    assert runtime.work_pool_name() == "athletics-pro"
    assert runtime.deployment_export_profile() == "real"


def test_publish_markdown_artifact_noops_without_prefect(monkeypatch):
    from src.orchestration.core import runtime

    monkeypatch.setattr(runtime, "PREFECT_AVAILABLE", False)

    assert runtime.publish_markdown_artifact("key", "body") is None
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `uv run pytest tests/test_prefect_runtime.py -v`

Expected: FAIL because `src.orchestration.core.runtime` does not exist.

- [ ] **Step 3: Implement runtime helpers**

Create `src/orchestration/core/runtime.py`:

```python
"""Runtime helpers for local Prefect deployments."""
from __future__ import annotations

import os
from typing import Optional

from .builder import PREFECT_AVAILABLE


def deployment_env() -> str:
    return os.environ.get("ATHLETICS_ENV", "local").strip() or "local"


def work_pool_name() -> str:
    return os.environ.get("ATHLETICS_WORK_POOL", "athletics-local").strip() or "athletics-local"


def deployment_export_profile() -> str:
    return os.environ.get("ATHLETICS_EXPORT_PROFILE", "real").strip() or "real"


def publish_markdown_artifact(key: str, markdown: str, description: Optional[str] = None) -> None:
    if not PREFECT_AVAILABLE:
        return
    try:
        from prefect.artifacts import create_markdown_artifact  # type: ignore
    except Exception:
        return
    create_markdown_artifact(key=key, markdown=markdown, description=description)
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `uv run pytest tests/test_prefect_runtime.py -v`

Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add src/orchestration/core/runtime.py tests/test_prefect_runtime.py
git commit -m "feat(prefect): add runtime deployment helpers"
```

---

### Task 2: Canonical Callable Runtime Path

**Files:**
- Modify: `src/orchestration/flows/athletes/etl.py`
- Modify: `src/orchestration/flows/sprint_trials/etl.py`
- Modify: `src/orchestration/flows/adr/etl.py`
- Modify: `src/orchestration/flows/rfea_ranking/etl.py`
- Modify: `src/orchestration/flows/export_sync/etl.py`
- Test: `tests/test_flow_callable_dispatch.py`

- [ ] **Step 1: Write tests proving CLI handlers call `__call__` instead of `run`**

Create `tests/test_flow_callable_dispatch.py`:

```python
import argparse

from src.orchestration.flows.adr.etl import AdrFlow
from src.orchestration.flows.athletes.etl import AthletesFlow
from src.orchestration.flows.export_sync.etl import ExportSyncFlow
from src.orchestration.flows.rfea_ranking.etl import RfeaRankingFlow
from src.orchestration.flows.sprint_trials.etl import SprintTrialsFlow


def _assert_handler_uses_callable(monkeypatch, flow, args):
    calls = []

    def fake_call(self, **kwargs):
        calls.append(kwargs)
        return {"ok": True}

    def forbidden_run(**kwargs):
        raise AssertionError("handler called run directly")

    monkeypatch.setattr(type(flow), "__call__", fake_call)
    monkeypatch.setattr(flow, "run", forbidden_run)

    assert flow._run_from_args(args) == 0
    assert len(calls) == 1


def test_athletes_handler_uses_callable(monkeypatch):
    _assert_handler_uses_callable(
        monkeypatch,
        AthletesFlow(),
        argparse.Namespace(layers=["silver"], date=None, export=False),
    )


def test_sprint_trials_handler_uses_callable(monkeypatch):
    _assert_handler_uses_callable(
        monkeypatch,
        SprintTrialsFlow(),
        argparse.Namespace(layers=["gold"], date=None, export=False),
    )


def test_adr_handler_uses_callable(monkeypatch):
    _assert_handler_uses_callable(
        monkeypatch,
        AdrFlow(),
        argparse.Namespace(collections=["encoder_sessions"], layers=["gold"], date=None, user=None, password=None, export=False),
    )


def test_rfea_handler_uses_callable(monkeypatch):
    _assert_handler_uses_callable(
        monkeypatch,
        RfeaRankingFlow(),
        argparse.Namespace(
            layers=["gold"],
            mode="season",
            season="2025",
            discovery_mode="ranking",
            search_terms=None,
            max_athletes=5000,
            max_pages=100,
            page_size=4000,
            max_pages_per_scope=25,
            include_foreign=True,
            all_modes=False,
            resume=False,
            reuse_filters=None,
            date=None,
            export=False,
        ),
    )


def test_export_sync_handler_uses_callable(monkeypatch):
    _assert_handler_uses_callable(
        monkeypatch,
        ExportSyncFlow(),
        argparse.Namespace(profile="real"),
    )
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `uv run pytest tests/test_flow_callable_dispatch.py -v`

Expected: FAIL because handlers call `self.run(...)` directly.

- [ ] **Step 3: Replace direct `.run(...)` calls in `_run_from_args`**

In each `_run_from_args`, change `self.run(...)` to `self(...)` with the same keyword arguments.

Example for `src/orchestration/flows/athletes/etl.py`:

```python
def _run_from_args(self, args: argparse.Namespace) -> int:
    self(layers=args.layers, date=args.date, export=args.export)
    return 0
```

Example for `src/orchestration/flows/export_sync/etl.py`:

```python
def _run_from_args(self, args: argparse.Namespace) -> int:
    self(profile=args.profile)
    return 0
```

- [ ] **Step 4: Run targeted tests**

Run: `uv run pytest tests/test_flow_callable_dispatch.py tests/test_base_flow.py -v`

Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add src/orchestration/flows tests/test_flow_callable_dispatch.py
git commit -m "fix(orchestration): route CLI through flow callable"
```

---

### Task 3: Prefect Deployment Entrypoints

**Files:**
- Create: `src/orchestration/prefect_deployments.py`
- Test: `tests/test_prefect_deployments.py`

- [ ] **Step 1: Write tests for thin entrypoints**

Create `tests/test_prefect_deployments.py`:

```python
from src.orchestration import prefect_deployments as deployments


class _FakeFlow:
    def __init__(self, calls):
        self.calls = calls

    def __call__(self, **kwargs):
        self.calls.append(kwargs)
        return {"kwargs": kwargs}


def test_athletes_entrypoint_calls_flow_callable(monkeypatch):
    calls = []
    monkeypatch.setattr(deployments, "AthletesFlow", lambda: _FakeFlow(calls))

    deployments.athletes(layers=["silver"], date="20250101", export=True, emit_metrics=False)

    assert calls == [{"layers": ["silver"], "date": "20250101", "export": True, "export_profile": "real", "emit_metrics": False}]


def test_sprint_trials_entrypoint_defaults_real_export(monkeypatch):
    calls = []
    monkeypatch.setattr(deployments, "SprintTrialsFlow", lambda: _FakeFlow(calls))

    deployments.sprint_trials(layers=["gold"], export=True)

    assert calls[0]["export_profile"] == "real"


def test_adr_entrypoint_passes_collections_and_credentials(monkeypatch):
    calls = []
    monkeypatch.setattr(deployments, "AdrFlow", lambda: _FakeFlow(calls))

    deployments.adr(collections=["encoder_sessions"], user="u", password="p", layers=["gold"])

    assert calls[0]["collections"] == ["encoder_sessions"]
    assert calls[0]["user"] == "u"
    assert calls[0]["password"] == "p"


def test_rfea_entrypoint_passes_resume_parameters(monkeypatch):
    calls = []
    monkeypatch.setattr(deployments, "RfeaRankingFlow", lambda: _FakeFlow(calls))

    deployments.rfea_ranking(layers=["bronze"], seasons=["2025"], resume=True, reuse_filters=True)

    assert calls[0]["seasons"] == ["2025"]
    assert calls[0]["resume"] is True
    assert calls[0]["reuse_filters"] is True


def test_export_sync_entrypoint_defaults_real_profile(monkeypatch):
    calls = []
    monkeypatch.setattr(deployments, "ExportSyncFlow", lambda: _FakeFlow(calls))

    deployments.export_sync()

    assert calls == [{"profile": "real", "emit_metrics": True}]
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `uv run pytest tests/test_prefect_deployments.py -v`

Expected: FAIL because `src.orchestration.prefect_deployments` does not exist.

- [ ] **Step 3: Implement deployment entrypoint module**

Create `src/orchestration/prefect_deployments.py`:

```python
"""Thin Prefect deployment entrypoints for local orchestration."""
from __future__ import annotations

from typing import Any, Dict, List, Optional

from .core.runtime import deployment_export_profile
from .flows.adr.etl import AdrFlow
from .flows.athletes.etl import AthletesFlow
from .flows.export_sync.etl import ExportSyncFlow
from .flows.rfea_ranking.etl import RfeaRankingFlow
from .flows.sprint_trials.etl import SprintTrialsFlow


def athletes(
    layers: Optional[List[str]] = None,
    date: Optional[str] = None,
    export: bool = False,
    export_profile: Optional[str] = None,
    emit_metrics: bool = True,
) -> Dict[str, Any]:
    return AthletesFlow()(
        layers=layers,
        date=date,
        export=export,
        export_profile=export_profile or deployment_export_profile(),
        emit_metrics=emit_metrics,
    )


def sprint_trials(
    layers: Optional[List[str]] = None,
    date: Optional[str] = None,
    export: bool = False,
    export_profile: Optional[str] = None,
    emit_metrics: bool = True,
) -> Dict[str, Any]:
    return SprintTrialsFlow()(
        layers=layers,
        date=date,
        export=export,
        export_profile=export_profile or deployment_export_profile(),
        emit_metrics=emit_metrics,
    )


def adr(
    collections: Optional[List[str]] = None,
    user: Optional[str] = None,
    password: Optional[str] = None,
    layers: Optional[List[str]] = None,
    date: Optional[str] = None,
    export: bool = False,
    export_profile: Optional[str] = None,
    emit_metrics: bool = True,
) -> Dict[str, Dict[str, Any]]:
    return AdrFlow()(
        collections=collections,
        user=user,
        password=password,
        layers=layers,
        date=date,
        export=export,
        export_profile=export_profile or deployment_export_profile(),
        emit_metrics=emit_metrics,
    )


def rfea_ranking(
    layers: Optional[List[str]] = None,
    mode: str = "full",
    seasons: Optional[List[str]] = None,
    discovery_mode: str = "ranking",
    search_terms: Optional[List[str]] = None,
    max_athletes: int = 5000,
    max_pages: int = 100,
    page_size: int = 4000,
    max_pages_per_scope: int = 25,
    include_foreign: bool = True,
    all_modes: bool = False,
    resume: bool = False,
    reuse_filters: Optional[bool] = None,
    date: Optional[str] = None,
    export: bool = False,
    export_profile: Optional[str] = None,
    emit_metrics: bool = True,
) -> Dict[str, Any]:
    return RfeaRankingFlow()(
        layers=layers,
        mode=mode,
        seasons=seasons,
        discovery_mode=discovery_mode,
        search_terms=search_terms,
        max_athletes=max_athletes,
        max_pages=max_pages,
        page_size=page_size,
        max_pages_per_scope=max_pages_per_scope,
        include_foreign=include_foreign,
        all_modes=all_modes,
        resume=resume,
        reuse_filters=reuse_filters,
        date=date,
        export=export,
        export_profile=export_profile or deployment_export_profile(),
        emit_metrics=emit_metrics,
    )


def export_sync(profile: Optional[str] = None, emit_metrics: bool = True) -> Dict[str, Any]:
    return ExportSyncFlow()(profile=profile or deployment_export_profile(), emit_metrics=emit_metrics)
```

- [ ] **Step 4: Run tests**

Run: `uv run pytest tests/test_prefect_deployments.py -v`

Expected: Some tests may now fail because flows do not yet accept `emit_metrics` or `export_profile`; keep those failures for Task 4.

- [ ] **Step 5: Commit only if tests pass after Task 4**

Do not commit this task alone if the new entrypoints cannot import because flow signatures reject parameters. Commit together with Task 4 if needed.

---

### Task 4: Export Tasks, Export Profile Override, And Metrics Parameters

**Files:**
- Modify: `src/orchestration/core/base_flow.py`
- Modify: `src/orchestration/flows/athletes/etl.py`
- Modify: `src/orchestration/flows/sprint_trials/etl.py`
- Modify: `src/orchestration/flows/adr/etl.py`
- Modify: `src/orchestration/flows/rfea_ranking/etl.py`
- Modify: `src/orchestration/flows/export_sync/etl.py`
- Test: `tests/test_prefect_export_tasks.py`

- [ ] **Step 1: Write tests for explicit export profiles and named export task wrappers**

Create `tests/test_prefect_export_tasks.py`:

```python
from pathlib import Path

from src.orchestration.flows.adr.etl import AdrFlow
from src.orchestration.flows.athletes.etl import AthletesFlow
from src.orchestration.flows.rfea_ranking.etl import RfeaRankingFlow
from src.orchestration.flows.sprint_trials.etl import SprintTrialsFlow
from src.utils.config import config


class _FakeDataFrame:
    def isEmpty(self):
        return False


def _patch_profiles(monkeypatch, tmp_path: Path):
    monkeypatch.setattr(
        config,
        "_pipeline_config",
        {
            "export_profile": "sample",
            "exports": {
                "sample": str(tmp_path / "sample"),
                "real": str(tmp_path / "real"),
            },
            "paths": {},
        },
    )


def test_athletes_export_profile_override_uses_real(monkeypatch, tmp_path):
    _patch_profiles(monkeypatch, tmp_path)
    flow = AthletesFlow()
    fake_df = _FakeDataFrame()
    writes = []

    monkeypatch.setattr(flow, "task_gold", lambda date, bronze_base: fake_df)
    monkeypatch.setattr("src.orchestration.flows.athletes.etl.JSONSink.run", lambda self, df, dest, partitions=None, **kwargs: writes.append(dest))

    flow.run(layers=["gold"], export=True, export_profile="real", emit_metrics=False)

    assert writes == [str(tmp_path / "real" / "athletes.json")]


def test_sprint_trials_has_named_export_task():
    flow = SprintTrialsFlow()
    assert hasattr(flow, "task_export")


def test_adr_has_named_export_task():
    flow = AdrFlow()
    assert hasattr(flow, "task_export")


def test_rfea_has_named_export_task():
    flow = RfeaRankingFlow()
    assert hasattr(flow, "task_export")
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `uv run pytest tests/test_prefect_export_tasks.py tests/test_prefect_deployments.py -v`

Expected: FAIL because flow signatures and export task wrappers are not implemented.

- [ ] **Step 3: Extend `BaseFlow.resolve_export_destination` usage**

No API change is required; `resolve_export_destination(export_filename, profile=None)` already supports explicit profiles. Use it in flow export code with the new `export_profile` run parameter.

- [ ] **Step 4: Add named export task wrappers to flow constructors**

In each ETL flow `__init__`, add a named task wrapper.

Example in `AthletesFlow.__init__`:

```python
self.task_export = self.make_task(self._export_gold, task_name="athletes_export")
```

Add equivalent wrappers:

```python
self.task_export = self.make_task(self._export_gold, task_name="sprint_trials_export")
self.task_export = self.make_task(self._export_collection, task_name="adr_export_collection")
self.task_export = self.make_task(self._export_gold, task_name="rfea_ranking_export")
```

- [ ] **Step 5: Add export helper methods**

Add this pattern to athletes, sprint trials, and RFEA:

```python
def _export_gold(self, df: Any, export_filename: str, export_profile: Optional[str] = None) -> str:
    dest = self.resolve_export_destination(export_filename, profile=export_profile)
    JSONSink().run(df, dest, partitions=None, format="json")
    logger.info(f"[{self.name}] exported Gold to JSON: {dest} (profile={export_profile or config.export_profile})")
    return dest
```

Add this ADR-specific helper:

```python
def _export_collection(self, df: Any, collection: str, export_profile: Optional[str] = None) -> Optional[str]:
    export_filename = EXPORT_FILENAMES.get(collection)
    if export_filename is None:
        logger.info(f"[{collection}] export skipped: no canonical export mapping")
        return None
    dest = self.resolve_export_destination(export_filename, profile=export_profile)
    JSONSink().run(df, dest, partitions=None, format="json")
    logger.info(f"[{collection}] exported Gold to JSON: {dest} (profile={export_profile or config.export_profile})")
    return dest
```

- [ ] **Step 6: Add `export_profile` and `emit_metrics` parameters to flow `run()` methods**

Update signatures:

```python
export_profile: Optional[str] = None,
emit_metrics: bool = True,
```

Use `export_profile` when calling `self.task_export(...)`. Keep `emit_metrics` unused until Task 6 if necessary, but include it in returned summary artifacts later.

- [ ] **Step 7: Run tests**

Run: `uv run pytest tests/test_prefect_export_tasks.py tests/test_prefect_deployments.py tests/test_adr_export_behavior.py tests/test_etl_export_cli.py -v`

Expected: PASS.

- [ ] **Step 8: Commit**

```bash
git add src/orchestration/prefect_deployments.py src/orchestration/flows tests/test_prefect_deployments.py tests/test_prefect_export_tasks.py
git commit -m "feat(prefect): add deployment entrypoints and export tasks"
```

---

### Task 5: Persisted Silver-To-Gold Boundaries

**Files:**
- Modify: `src/orchestration/flows/sprint_trials/etl.py`
- Modify: `src/orchestration/flows/adr/etl.py`
- Modify: `src/orchestration/flows/rfea_ranking/etl.py`
- Test: `tests/test_persisted_gold_boundaries.py`

- [ ] **Step 1: Write tests proving gold reads persisted silver tables**

Create `tests/test_persisted_gold_boundaries.py`:

```python
from src.orchestration.flows.adr.etl import AdrFlow
from src.orchestration.flows.rfea_ranking.etl import RfeaRankingFlow
from src.orchestration.flows.sprint_trials.etl import SprintTrialsFlow


class _FakeSpark:
    def __init__(self):
        self.tables = []

    def table(self, name):
        self.tables.append(name)
        return f"table:{name}"


def test_sprint_trials_gold_reads_persisted_silver_even_after_silver(monkeypatch):
    spark = _FakeSpark()
    flow = SprintTrialsFlow()
    calls = []

    monkeypatch.setattr(flow, "task_silver", lambda date: "same-run-silver")
    monkeypatch.setattr(flow, "task_gold", lambda source: calls.append(source) or "gold")
    monkeypatch.setattr("src.orchestration.flows.sprint_trials.etl.config.get_spark", lambda: spark)

    flow.run(layers=["silver", "gold"], emit_metrics=False)

    assert spark.tables == ["silver.sprint_trials"]
    assert calls == ["table:silver.sprint_trials"]


def test_adr_gold_reads_persisted_silver_even_after_silver(monkeypatch):
    spark = _FakeSpark()
    flow = AdrFlow()
    calls = []

    monkeypatch.setattr(flow, "task_silver", lambda collection, date: "same-run-silver")
    monkeypatch.setattr(flow, "task_gold", lambda source, collection: calls.append((source, collection)) or "gold")
    monkeypatch.setattr("src.orchestration.flows.adr.etl.config.get_spark", lambda: spark)

    flow.run(collections=["encoder_sessions"], layers=["silver", "gold"], emit_metrics=False)

    assert spark.tables == ["silver.adr_encoder_sessions"]
    assert calls == [("table:silver.adr_encoder_sessions", "encoder_sessions")]


def test_rfea_gold_reads_persisted_silver_even_after_silver(monkeypatch):
    spark = _FakeSpark()
    flow = RfeaRankingFlow()
    calls = []

    monkeypatch.setattr(flow, "task_silver", lambda date: "same-run-silver")
    monkeypatch.setattr(flow, "task_gold", lambda source: calls.append(source) or "gold")
    monkeypatch.setattr("src.orchestration.flows.rfea_ranking.etl.config.get_spark", lambda: spark)

    flow.run(layers=["silver", "gold"], emit_metrics=False)

    assert spark.tables == ["silver.rfea_ranking"]
    assert calls == ["table:silver.rfea_ranking"]
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `uv run pytest tests/test_persisted_gold_boundaries.py -v`

Expected: FAIL because flows still pass same-run `silver_df` to gold.

- [ ] **Step 3: Change sprint trials gold source**

In `SprintTrialsFlow.run`, replace:

```python
source = silver_df if silver_df is not None else config.get_spark().table("silver.sprint_trials")
gold_df = self.task_gold(source)
```

with:

```python
source = config.get_spark().table("silver.sprint_trials")
gold_df = self.task_gold(source)
```

- [ ] **Step 4: Change ADR gold source**

In `AdrFlow.run`, replace:

```python
source = silver_df if silver_df is not None else config.get_spark().table(f"silver.adr_{collection}")
gold_df = self.task_gold(source, collection)
```

with:

```python
source = config.get_spark().table(f"silver.adr_{collection}")
gold_df = self.task_gold(source, collection)
```

- [ ] **Step 5: Change RFEA gold source**

In `RfeaRankingFlow.run`, replace the conditional `source = (...)` block with:

```python
source = config.get_spark().table("silver.rfea_ranking")
gold_df = self.task_gold(source)
```

- [ ] **Step 6: Run targeted tests**

Run: `uv run pytest tests/test_persisted_gold_boundaries.py tests/test_sprint_trials_etl.py tests/test_rfea_ranking_flow.py tests/test_adr_export_behavior.py -v`

Expected: PASS.

- [ ] **Step 7: Commit**

```bash
git add src/orchestration/flows tests/test_persisted_gold_boundaries.py
git commit -m "feat(orchestration): use persisted silver gold inputs"
```

---

### Task 6: Prefect Artifacts And Run Summaries

**Files:**
- Modify: `src/orchestration/core/base_flow.py`
- Modify: `src/orchestration/flows/athletes/etl.py`
- Modify: `src/orchestration/flows/sprint_trials/etl.py`
- Modify: `src/orchestration/flows/adr/etl.py`
- Modify: `src/orchestration/flows/rfea_ranking/etl.py`
- Modify: `src/orchestration/flows/export_sync/etl.py`
- Test: `tests/test_prefect_run_summaries.py`

- [ ] **Step 1: Write tests for summary artifacts**

Create `tests/test_prefect_run_summaries.py`:

```python
from src.orchestration.flows.athletes.etl import AthletesFlow


def test_emit_metrics_false_does_not_publish(monkeypatch):
    flow = AthletesFlow()
    published = []

    monkeypatch.setattr(flow, "task_silver", lambda date, bronze_base: None)
    monkeypatch.setattr("src.orchestration.flows.athletes.etl.publish_markdown_artifact", lambda *args, **kwargs: published.append(args))

    flow.run(layers=["silver"], emit_metrics=False)

    assert published == []


def test_emit_metrics_true_publishes_layers(monkeypatch):
    flow = AthletesFlow()
    published = []

    monkeypatch.setattr(flow, "task_silver", lambda date, bronze_base: None)
    monkeypatch.setattr("src.orchestration.flows.athletes.etl.publish_markdown_artifact", lambda *args, **kwargs: published.append(args))

    flow.run(layers=["silver"], emit_metrics=True)

    assert len(published) == 1
    assert "silver" in published[0][1]
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `uv run pytest tests/test_prefect_run_summaries.py -v`

Expected: FAIL because flows do not publish summaries.

- [ ] **Step 3: Add a small summary formatter in `BaseFlow`**

Add to `BaseFlow`:

```python
def publish_run_summary(self, *, title: str, details: Dict[str, Any], emit_metrics: bool = True) -> None:
    if not emit_metrics:
        return
    from .runtime import publish_markdown_artifact

    lines = [f"# {title}", ""]
    for key, value in details.items():
        lines.append(f"- **{key}:** `{value}`")
    publish_markdown_artifact(
        key=f"{self.name.replace('_', '-')}-run-summary",
        markdown="\n".join(lines),
        description=f"{self.name} run summary",
    )
```

- [ ] **Step 4: Call `publish_run_summary` at the end of each flow**

In each `run()` method, after logging completion and before `return`, call:

```python
self.publish_run_summary(
    title="<flow name> run summary",
    details={
        "layers": sorted(_layers),
        "export": export,
        "export_profile": export_profile or config.export_profile,
    },
    emit_metrics=emit_metrics,
)
```

For `ExportSyncFlow.run`, use:

```python
self.publish_run_summary(
    title="export-sync run summary",
    details={"profile": profile, "synced": sorted(results)},
    emit_metrics=emit_metrics,
)
```

- [ ] **Step 5: Run tests**

Run: `uv run pytest tests/test_prefect_run_summaries.py tests/test_base_flow.py -v`

Expected: PASS.

- [ ] **Step 6: Commit**

```bash
git add src/orchestration/core/base_flow.py src/orchestration/flows tests/test_prefect_run_summaries.py
git commit -m "feat(prefect): publish flow run summaries"
```

---

### Task 7: Local `prefect.yaml` Deployments

**Files:**
- Create: `prefect.yaml`
- Test: `tests/test_prefect_yaml.py`

- [ ] **Step 1: Write tests for deployment definitions**

Create `tests/test_prefect_yaml.py`:

```python
from pathlib import Path

import yaml


def _prefect_yaml():
    return yaml.safe_load(Path("prefect.yaml").read_text(encoding="utf-8"))


def test_prefect_yaml_has_five_deployments():
    data = _prefect_yaml()
    names = {deployment["name"] for deployment in data["deployments"]}

    assert names == {
        "athletes/{{ $ATHLETICS_ENV | default('local') }}",
        "sprint-trials/{{ $ATHLETICS_ENV | default('local') }}",
        "adr/{{ $ATHLETICS_ENV | default('local') }}",
        "rfea-ranking/{{ $ATHLETICS_ENV | default('local') }}",
        "export-sync/{{ $ATHLETICS_ENV | default('local') }}",
    }


def test_prefect_yaml_uses_process_work_pool_env_default():
    data = _prefect_yaml()
    for deployment in data["deployments"]:
        assert deployment["work_pool"]["name"] == "{{ $ATHLETICS_WORK_POOL | default('athletics-local') }}"


def test_prefect_yaml_schedules_are_paused():
    data = _prefect_yaml()
    for deployment in data["deployments"]:
        assert deployment["schedules"][0]["active"] is False


def test_rfea_schedule_is_weekly():
    data = _prefect_yaml()
    rfea = next(deployment for deployment in data["deployments"] if deployment["entrypoint"].endswith(":rfea_ranking"))
    assert rfea["schedules"][0]["cron"] == "0 6 * * 1"
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `uv run pytest tests/test_prefect_yaml.py -v`

Expected: FAIL because `prefect.yaml` does not exist.

- [ ] **Step 3: Create `prefect.yaml`**

Create `prefect.yaml`:

```yaml
name: athletics-pipeline
prefect-version: 3

deployments:
  - name: "athletes/{{ $ATHLETICS_ENV | default('local') }}"
    entrypoint: src/orchestration/prefect_deployments.py:athletes
    work_pool:
      name: "{{ $ATHLETICS_WORK_POOL | default('athletics-local') }}"
      work_queue_name: default
    parameters:
      layers: null
      date: null
      export: false
      export_profile: "{{ $ATHLETICS_EXPORT_PROFILE | default('real') }}"
      emit_metrics: true
    schedules:
      - cron: "0 6 * * *"
        timezone: Europe/Madrid
        active: false

  - name: "sprint-trials/{{ $ATHLETICS_ENV | default('local') }}"
    entrypoint: src/orchestration/prefect_deployments.py:sprint_trials
    work_pool:
      name: "{{ $ATHLETICS_WORK_POOL | default('athletics-local') }}"
      work_queue_name: default
    parameters:
      layers: null
      date: null
      export: false
      export_profile: "{{ $ATHLETICS_EXPORT_PROFILE | default('real') }}"
      emit_metrics: true
    schedules:
      - cron: "30 6 * * *"
        timezone: Europe/Madrid
        active: false

  - name: "adr/{{ $ATHLETICS_ENV | default('local') }}"
    entrypoint: src/orchestration/prefect_deployments.py:adr
    work_pool:
      name: "{{ $ATHLETICS_WORK_POOL | default('athletics-local') }}"
      work_queue_name: default
    parameters:
      collections: null
      user: null
      password: null
      layers: null
      date: null
      export: false
      export_profile: "{{ $ATHLETICS_EXPORT_PROFILE | default('real') }}"
      emit_metrics: true
    schedules:
      - cron: "0 7 * * *"
        timezone: Europe/Madrid
        active: false

  - name: "rfea-ranking/{{ $ATHLETICS_ENV | default('local') }}"
    entrypoint: src/orchestration/prefect_deployments.py:rfea_ranking
    work_pool:
      name: "{{ $ATHLETICS_WORK_POOL | default('athletics-local') }}"
      work_queue_name: default
    parameters:
      layers: null
      mode: full
      seasons: null
      discovery_mode: ranking
      search_terms: null
      max_athletes: 5000
      max_pages: 100
      page_size: 4000
      max_pages_per_scope: 25
      include_foreign: true
      all_modes: false
      resume: false
      reuse_filters: null
      date: null
      export: false
      export_profile: "{{ $ATHLETICS_EXPORT_PROFILE | default('real') }}"
      emit_metrics: true
    schedules:
      - cron: "0 6 * * 1"
        timezone: Europe/Madrid
        active: false

  - name: "export-sync/{{ $ATHLETICS_ENV | default('local') }}"
    entrypoint: src/orchestration/prefect_deployments.py:export_sync
    work_pool:
      name: "{{ $ATHLETICS_WORK_POOL | default('athletics-local') }}"
      work_queue_name: default
    parameters:
      profile: "{{ $ATHLETICS_EXPORT_PROFILE | default('real') }}"
      emit_metrics: true
    schedules:
      - cron: "30 7 * * *"
        timezone: Europe/Madrid
        active: false
```

- [ ] **Step 4: Validate Prefect syntax against installed version**

Run: `uv run prefect deploy --help`

Expected: command exists and shows deployment help.

Run: `uv run python -c "import yaml; data=yaml.safe_load(open('prefect.yaml', encoding='utf-8')); print(len(data['deployments']))"`

Expected: prints `5`. If Prefect 3 rejects the schedule key shape when deployments are applied, adjust `prefect.yaml` to the installed version's documented schedule format, then update `tests/test_prefect_yaml.py` accordingly.

- [ ] **Step 5: Run tests**

Run: `uv run pytest tests/test_prefect_yaml.py -v`

Expected: PASS.

- [ ] **Step 6: Commit**

```bash
git add prefect.yaml tests/test_prefect_yaml.py
git commit -m "feat(prefect): define local deployments"
```

---

### Task 8: Documentation

**Files:**
- Modify: `README.md`
- Test: manual doc review plus command checks from Task 9

- [ ] **Step 1: Add local Prefect setup section**

Add after the existing Usage introduction in `README.md`:

```markdown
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
export-sync/local
```

Schedules are defined but paused by default. Manual runs from the UI or CLI use the same deployment as future scheduled runs, so history stays in one place.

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
```

- [ ] **Step 2: Fix programmatic invocation docs**

Change the README example from `flow.run(...)` to `flow(...)`:

```python
from src.orchestration.flows.athletes.etl import AthletesFlow

flow = AthletesFlow()
result = flow(layers=["silver", "gold"])
result["gold"].show(5, truncate=False)
```

- [ ] **Step 3: Add Databricks DAB mapping note**

Add this paragraph to the Prefect section:

```markdown
The mental model is similar to Databricks Asset Bundles: `prefect.yaml` is the deployment manifest, the local process work pool is the execution target, each deployment carries parameters and a paused schedule, and the flow code remains the reusable job implementation.
```

- [ ] **Step 4: Commit**

```bash
git add README.md
git commit -m "docs(prefect): document local deployments"
```

---

### Task 9: Final Verification

**Files:**
- No source edits expected unless verification exposes issues.

- [ ] **Step 1: Run targeted tests**

Run: `uv run pytest tests/test_prefect_runtime.py tests/test_flow_callable_dispatch.py tests/test_prefect_deployments.py tests/test_prefect_export_tasks.py tests/test_persisted_gold_boundaries.py tests/test_prefect_run_summaries.py tests/test_prefect_yaml.py -v`

Expected: PASS.

- [ ] **Step 2: Run broader orchestration/export tests**

Run: `uv run pytest tests/test_base_flow.py tests/test_etl_export_cli.py tests/test_adr_export_behavior.py tests/test_export_profile.py tests/test_export_paths.py tests/test_export_sync_flow.py tests/test_sprint_trials_etl.py tests/test_rfea_ranking_flow.py -v`

Expected: PASS.

- [ ] **Step 3: Validate Prefect deployment configuration**

Run: `uv run prefect deploy --help`

Expected: command exists and shows deployment help.

Run: `uv run pytest tests/test_prefect_yaml.py -v`

Expected: PASS.

- [ ] **Step 4: Check worktree**

Run: `git status --short --branch`

Expected: clean working tree after commits, on `feat/prefect-deployments`.

---

## Self-Review

- Spec coverage: the plan covers local server/work pool docs, five deployments, paused schedules, env suffix naming, callable runtime path, persisted gold inputs, export tasks/default real profile, artifacts, and documentation.
- Placeholder scan: no task uses TBD/TODO/fill-in-later. The only conditional is Prefect schedule syntax verification, with an explicit correction path tied to installed Prefect behavior.
- Type consistency: `export_profile: Optional[str]`, `emit_metrics: bool`, and deployment entrypoint names are consistent across tasks. Flow callables use existing `BaseFlow.__call__()`.

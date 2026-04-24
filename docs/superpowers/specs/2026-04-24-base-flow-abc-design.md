# BaseFlow ABC & Unified Flow Registration

Generated: 2026-04-24

---

## Problem

The two flow modules (`sprint_trials/etl.py`, `adr/etl.py`) and the unified CLI
(`flows/__init__.py`) have grown independently with no shared contract:

- `ALL_LAYERS` is copy-pasted into both flow files
- Prefect task wrapping is done ad-hoc with module-level `_t_bronze`, `_t_silver`, `_t_gold`
  variables — no consistent naming convention, no shared mechanism
- CLI subcommands are manually hard-coded in `flows/__init__.py` — adding a flow requires
  editing it and remembering to wire up all the argparse args
- No parallel task execution support unless Prefect is installed (`.submit()` does not exist
  on plain callables returned by `_wrap_as_task` when `PREFECT_AVAILABLE=False`)
- No enforced contract for what constitutes a "flow" in this codebase

---

## Goals

1. A `BaseFlow` ABC that every flow implements — contract enforced by Python, not convention
2. `make_task()` on the ABC for consistent Prefect task registration and `.submit()` support
3. Each flow owns its own CLI subparser — `flows/__init__.py` loops a registry, no manual edits
4. Prefect UI shows each flow and its tasks with meaningful names automatically
5. Parallel task execution works with or without Prefect installed

---

## Out of scope

- Migrating `build_flow` factory (already a different, connector-oriented pattern)
- Changing step definitions in `queries.py` files
- Adding new flows beyond the two being migrated
- Changing `src/etl/` step-level functions

---

## New module: `src/orchestration/core/base_flow.py`

### `_ImmediateFuture`

A minimal future for the no-Prefect case. Mirrors the `.result()` interface of
Prefect's `PrefectFuture` so flow code can always call `.result()` regardless of
whether Prefect is installed.

```python
class _ImmediateFuture:
    def __init__(self, result): self._result = result
    def result(self): return self._result
```

### `TaskWrapper`

Wraps either a Prefect task or a plain callable. Always exposes two calling modes:

- `__call__(*args, **kwargs)` — direct, blocking execution
- `submit(*args, **kwargs)` — returns a future; delegates to Prefect's `.submit()` when
  available, otherwise executes immediately and wraps the result in `_ImmediateFuture`

```python
class TaskWrapper:
    def __init__(self, task, is_prefect: bool): ...
    def __call__(self, *args, **kwargs): ...
    def submit(self, *args, **kwargs): ...  # always returns something with .result()
```

### `BaseFlow` ABC

```python
class BaseFlow(ABC):
    name: str        # required on every subclass; used as flow name and task prefix
    help: str = ""   # shown in CLI --help

    def __init__(self):
        self._flow = _wrap_as_flow(self.run, name=self.name)

    def make_task(self, fn, task_name: str = None) -> TaskWrapper:
        ...

    @abstractmethod
    def run(self, **kwargs): ...

    @abstractmethod
    def add_subparser(self, sub): ...

    def __call__(self, **kwargs):
        return self._flow(**kwargs)
```

**`make_task(fn, task_name=None) -> TaskWrapper`**

Wraps `fn` as a Prefect `@task` via `_wrap_as_task`, then returns a `TaskWrapper`.
Default task name: `{self.name}_{fn.__name__}` with any leading underscores stripped
from `fn.__name__` (so `self._ingest` → `sprint_trials_ingest`, not
`sprint_trials__ingest`). Flows call this in `__init__` to register their layer
functions. For clarity, passing an explicit `task_name` is always preferred.

**`run(**kwargs)`**

Abstract. The pipeline body. Gets wrapped as a Prefect `@flow` in `__init__`. Each
subclass defines its own signature — no `layers`/`date`/`export` enforced at the ABC
level.

**`add_subparser(sub)`**

Abstract. Receives the argparse `_SubParsersAction`, adds a subparser with the flow's
own arguments, and sets `p.set_defaults(func=self._run_from_args)` for dispatch.
Each subclass also defines `_run_from_args(self, args)` as the bridge between
`argparse.Namespace` and `self.run()`.

**`__call__(**kwargs)`**

Delegates to the Prefect-wrapped flow. Makes each `BaseFlow` instance callable the
same way the current module-level `sprint_trials_etl_flow` variable is.

---

## Updated `flows/__init__.py`

```python
from .sprint_trials.etl import SprintTrialsFlow
from .adr.etl import AdrFlow

_REGISTRY: list[BaseFlow] = [SprintTrialsFlow(), AdrFlow()]

def main(argv=None):
    parser = argparse.ArgumentParser(prog="flows")
    sub = parser.add_subparsers(dest="cmd", required=False)
    for flow in _REGISTRY:
        flow.add_subparser(sub)
    args = parser.parse_args(argv)
    if hasattr(args, "func"):
        return args.func(args)
    # fallback: legacy run/prefect subcommands for the athletics_etl flow
    ...
```

Adding a new flow in the future: instantiate and append to `_REGISTRY`. No other
edits to `flows/__init__.py` needed.

The legacy `run` and `prefect` subcommands for the athletics ETL flow are preserved
in `main()` as a fallback block — they are not part of the BaseFlow pattern (that
flow uses `build_flow` factory, not the ABC).

---

## Flow migration pattern

Each existing flow module:

1. Defines `class XFlow(BaseFlow)` with `name = "x_name"`
2. `__init__` calls `super().__init__()` then registers tasks with `self.make_task()`
3. Layer functions (`_bronze`, `_silver`, `_gold`, any additional steps) become private
   methods on the class
4. `run()` body is the current `_x_pipeline` function, now orchestrating `self.task_*`
5. `add_subparser()` moves the argparse block currently in `flows/__init__.py`
6. `_run_from_args(self, args)` bridges `argparse.Namespace` → `self.run(**kwargs)`
7. Module-level alias `x_etl_flow = XFlow()` is preserved for backward compatibility
   with any external callers

### Example: multiple silver steps with parallel execution

```python
class SprintTrialsFlow(BaseFlow):
    name = "sprint_trials"
    help = "Sprint Trials medallion pipeline (Bronze → Silver → Gold)"

    def __init__(self):
        super().__init__()
        self.task_bronze       = self.make_task(self._ingest)
        self.task_silver_norm  = self.make_task(self._normalize)
        self.task_silver_valid = self.make_task(self._validate)
        self.task_gold         = self.make_task(self._metrics)

    def run(self, layers=None, date=None, export=False):
        _layers = set(layers or ALL_LAYERS)
        silver_df = None

        if "bronze" in _layers:
            self.task_bronze()

        if "silver" in _layers:
            # sequential
            df = self.task_silver_norm(date)
            silver_df = self.task_silver_valid(df)

            # or parallel, when two silver steps are independent:
            # f1 = self.task_silver_norm.submit(date)
            # f2 = self.task_silver_extra.submit(date)
            # df1, df2 = f1.result(), f2.result()

        if "gold" in _layers:
            source = silver_df or config.get_spark().table("silver.sprint_trials")
            self.task_gold(source, export=export)

    def add_subparser(self, sub):
        p = sub.add_parser(self.name.replace("_", "-"), help=self.help)
        p.add_argument("--layer", dest="layers", nargs="+",
                       choices=list(ALL_LAYERS), default=None, metavar="LAYER")
        p.add_argument("--date", default=None)
        p.add_argument("--export", action="store_true", default=False)
        p.set_defaults(func=self._run_from_args)

    def _run_from_args(self, args):
        self.run(layers=args.layers, date=args.date, export=args.export)
        return 0
```

`ALL_LAYERS` is defined once in `base_flow.py` and imported by both flow classes.

---

## Prefect UI visibility

| Element | Prefect UI name |
|---|---|
| `SprintTrialsFlow.__call__()` | `sprint_trials` (flow run) |
| `self.task_bronze` | `sprint_trials__ingest` |
| `self.task_silver_norm` | `sprint_trials__normalize` |
| `self.task_silver_valid` | `sprint_trials__validate` |
| `self.task_gold` | `sprint_trials__metrics` |

Each registered task appears in the run graph. Concurrent tasks (`.submit()`) are
shown as parallel branches by Prefect's task runner.

---

## Parallel execution contract

`TaskWrapper.submit()` always returns an object with `.result()`:

- **Prefect available**: delegates to Prefect's `task.submit()` → `PrefectFuture`
- **Prefect not available**: runs immediately, wraps result in `_ImmediateFuture`

Flow code written with `.submit()` is valid in both environments. Without Prefect the
execution is sequential; with Prefect it is concurrent according to the task runner
configured on the flow.

---

## Testing

- `BaseFlow` subclasses are fully testable without Prefect: when `PREFECT_AVAILABLE=False`,
  `_wrap_as_task` and `_wrap_as_flow` pass through plain callables
- `TaskWrapper.submit()` falls back to immediate execution — no mocking required
- `add_subparser()` is testable by building a parser and calling `parse_args(["sprint-trials", "--layer", "silver"])`
- `_run_from_args()` is testable independently of argparse by constructing a
  `argparse.Namespace` directly

---

## Files changed

| File | Change |
|---|---|
| `src/orchestration/core/base_flow.py` | NEW — `_ImmediateFuture`, `TaskWrapper`, `BaseFlow`, `ALL_LAYERS` (moved from both flow files; local copies removed) |
| `src/orchestration/core/builder.py` | No change |
| `src/orchestration/flows/__init__.py` | Replace manual CLI blocks with `_REGISTRY` loop; keep legacy `run`/`prefect` fallback |
| `src/orchestration/flows/sprint_trials/etl.py` | Add `SprintTrialsFlow(BaseFlow)`; keep `sprint_trials_etl_flow = SprintTrialsFlow()` alias |
| `src/orchestration/flows/adr/etl.py` | Add `AdrFlow(BaseFlow)`; keep `adr_etl_flow = AdrFlow()` alias |

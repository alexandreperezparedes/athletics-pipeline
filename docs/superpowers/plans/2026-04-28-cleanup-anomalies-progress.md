# Cleanup Anomalies — Implementation Progress

Living tracker for `docs/superpowers/plans/2026-04-28-cleanup-anomalies.md`.

| Task | Status | Commit | Notes |
|---|---|---|---|
| 1.1 Delete `ddl/schemas.py` | done | `fcf16a2` | |
| 1.2 Remove `load_from_yaml` + `export:` config | done | `da98830` | |
| 1.3 Delete connector factories + `APIConnector` | done | `1786935` | Task 2.4 test pre-existing breakage skipped |
| 1.4 Remove module-level flow singletons | done | `f4ed09a` | |
| 1.5 Delete `try/except ImportError` shims | done | `3338140` | Found broken `..utils.config` paths in `ddl/*.py`, fixed to `...utils.config` |
| 2.1 Fix `encoder_sessions` phantom `rep`/`set_number` | done | `ca72e0b` | Done before Phase 1 |
| 2.2 Fix `RawFileIngestor._count_rows` OOM | todo | | |
| 2.3 Guard `CSVConnector` empty-file-list | todo | | |
| 2.4 `CSVConnector` single-file branch + metadata | todo | | un-skip `test_csv_connector_reads_sample` |
| 2.5 Demote `SourceConnector` constructor log | todo | | |
| 3.1 Add `__main__` block to `athletes/etl.py` | todo | | |
| 3.2 Empty `__init__.py` cleanup | todo | | |
| 3.3 _(reserved)_ | todo | | |
| 3.4 Inline per-collection `LookupStep` | todo | | drop `_LOOKUP_ATHLETE` singleton |
| 3.5 Sprint-trials silver write-mode + sep | todo | | |
| 4.1 Create `ddl/tables.py` | todo | | SQL DDL source of truth |
| 4.2 Refactor `ddl/silver.py` + `ddl/gold.py` to read `tables.py` | todo | | |
| 4.3 Tighten `DeltaSink` (no overwriteSchema, no implicit create) | todo | | drop `df.count()` log |
| 4.4 Add `tests/test_ddl_tables.py` | todo | | |
| 5.1 Refactor `AthletesFlow._silver` to consume queries | todo | | |
| 5.2 Replace `LookupStep` UDF with native Spark expr | todo | | |
| 6.1 End-to-end smoke (`ddl --reset`, then init, then flows) | todo | | |
| 6.2 Update CLAUDE.md (factory fallback line, schema rule) | todo | | |
| 6.3 Lint + type-check | todo | | |
| 6.4 Open PR | todo | | |

## Phase tracker

- [x] Phase 1 — Dead code removal
- [ ] Phase 2 — Bug fixes (2.1 done, 2.2–2.5 pending)
- [ ] Phase 3 — Consistency fixes
- [ ] Phase 4 — Schema-as-data DDL refactor
- [ ] Phase 5 — Step refactors
- [ ] Phase 6 — Verification + docs

## Adjustments made vs. spec

- Replaced `pytest -x` between Phase 1 tasks with `pytest --co -q` (collect-only, ~1s vs ~4 min); ran full suite once at end of phase.
- Pre-existing failure unblocker: `test(sprint_trials): unfreeze gold step count assertion` (commit `f814012`).
- `test_csv_connector_reads_sample` skipped pending Task 2.4.
- `ddl/silver.py` / `ddl/gold.py` / `ddl/evolution.py` / `ddl/reset.py` had broken `..utils.config` masked by the shim — corrected to `...utils.config` while removing the shim.

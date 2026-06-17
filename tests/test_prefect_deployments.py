import subprocess
import sys

from src.orchestration import prefect_deployments as deployments
from src.orchestration.ddl import evolution as ddl_evolution


def test_deployment_entrypoints_load_as_prefect_flows():
    from prefect.flows import Flow, load_flow_from_entrypoint

    expected_names = {
        "src.orchestration.prefect_deployments:athletes": "athletes",
        "src.orchestration.prefect_deployments:sprint_trials": "sprint-trials",
        "src.orchestration.prefect_deployments:adr": "adr",
        "src.orchestration.prefect_deployments:rfea_ranking": "rfea-ranking",
        "src.orchestration.prefect_deployments:chronojump": "chronojump",
        "src.orchestration.prefect_deployments:jumps": "jumps",
        "src.orchestration.prefect_deployments:adr_jumps": "adr-jumps",
        "src.orchestration.prefect_deployments:chronojump_jumps": "chronojump-jumps",
        "src.orchestration.prefect_deployments:jump_types": "jump-types",
        "src.orchestration.prefect_deployments:jump_results": "jump-results",
        "src.orchestration.prefect_deployments:exercises": "exercises",
        "src.orchestration.prefect_deployments:export_sync": "export-sync",
        "src.orchestration.prefect_deployments:schema_evolution": "schema-evolution",
    }

    for entrypoint, name in expected_names.items():
        loaded_flow = load_flow_from_entrypoint(entrypoint)
        assert isinstance(loaded_flow, Flow)
        assert loaded_flow.name == name


def test_deployment_entrypoint_loads_in_clean_process():
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "from prefect.flows import load_flow_from_entrypoint; "
                "flow = load_flow_from_entrypoint("
                "'src.orchestration.prefect_deployments:athletes'"
                "); "
                "assert flow.name == 'athletes'"
            ),
        ],
        capture_output=True,
        text=True,
    )

    assert result.returncode == 0, result.stderr


class _FakeFlow:
    def __init__(self, calls):
        self.calls = calls

    def __call__(self, **kwargs):
        raise AssertionError("deployment entrypoint called flow callable")

    def run(self, **kwargs):
        self.calls.append(kwargs)
        return {"kwargs": kwargs}


def _call_entrypoint(entrypoint, **kwargs):
    return entrypoint.fn(**kwargs)


def test_athletes_entrypoint_calls_run_directly(monkeypatch):
    calls = []
    monkeypatch.setattr(deployments, "AthletesFlow", lambda: _FakeFlow(calls))

    _call_entrypoint(
        deployments.athletes, layers=["silver"], date="20250101", export=True, emit_metrics=False
    )

    assert calls == [
        {
            "layers": ["silver"],
            "date": "20250101",
            "export": True,
            "export_profile": "real",
            "emit_metrics": False,
            "dependencies": True,
        }
    ]


def test_athletes_entrypoint_can_disable_dependencies(monkeypatch):
    calls = []
    monkeypatch.setattr(deployments, "AthletesFlow", lambda: _FakeFlow(calls))

    _call_entrypoint(deployments.athletes, layers=["silver"], dependencies=False)

    assert calls[0]["dependencies"] is False


def test_sprint_trials_entrypoint_defaults_real_export(monkeypatch):
    calls = []
    monkeypatch.setattr(deployments, "SprintTrialsFlow", lambda: _FakeFlow(calls))

    _call_entrypoint(deployments.sprint_trials, layers=["gold"], export=True)

    assert calls[0]["export_profile"] == "real"
    assert calls[0]["dependencies"] is True


def test_adr_entrypoint_passes_collections_and_credentials(monkeypatch):
    calls = []
    monkeypatch.setattr(deployments, "AdrFlow", lambda: _FakeFlow(calls))

    _call_entrypoint(
        deployments.adr,
        collections=["encoder_sessions"],
        user="u",
        password="p",
        layers=["gold"],
    )

    assert calls[0]["collections"] == ["encoder_sessions"]
    assert calls[0]["user"] == "u"
    assert calls[0]["password"] == "p"
    assert calls[0]["dependencies"] is True


def test_rfea_entrypoint_passes_resume_parameters(monkeypatch):
    calls = []
    monkeypatch.setattr(deployments, "RfeaRankingFlow", lambda: _FakeFlow(calls))

    _call_entrypoint(
        deployments.rfea_ranking,
        layers=["bronze"],
        seasons=["2025"],
        resume=True,
        reuse_filters=True,
    )

    assert calls[0]["seasons"] == ["2025"]
    assert calls[0]["resume"] is True
    assert calls[0]["reuse_filters"] is True
    assert calls[0]["dependencies"] is True


def test_chronojump_entrypoint_passes_source_and_mode(monkeypatch):
    calls = []
    monkeypatch.setattr(deployments, "ChronojumpFlow", lambda: _FakeFlow(calls))

    _call_entrypoint(
        deployments.chronojump,
        layers=["bronze"],
        mode="incremental",
        source_path="chronojump.db",
        source_strategy="snapshot_file",
    )

    assert calls[0]["mode"] == "incremental"
    assert calls[0]["source_path"] == "chronojump.db"
    assert calls[0]["source_strategy"] == "snapshot_file"


def test_jumps_entrypoint_passes_source_and_use_case_parameters(monkeypatch):
    calls = []
    monkeypatch.setattr(deployments, "JumpsFlow", lambda: _FakeFlow(calls))

    _call_entrypoint(
        deployments.jumps,
        layers=["gold"],
        mode="incremental",
        source_path="chronojump.db",
        user="adr-user",
        password="adr-password",
        date="20260102",
        export=True,
    )

    assert calls[0]["export"] is True
    assert calls[0]["layers"] == ["gold"]
    assert calls[0]["mode"] == "incremental"
    assert calls[0]["source_path"] == "chronojump.db"
    assert calls[0]["user"] == "adr-user"
    assert calls[0]["password"] == "adr-password"
    assert calls[0]["date"] == "20260102"
    assert calls[0]["dependencies"] is True


def test_export_sync_entrypoint_defaults_real_profile(monkeypatch):
    calls = []
    monkeypatch.setattr(deployments, "ExportSyncFlow", lambda: _FakeFlow(calls))

    _call_entrypoint(deployments.export_sync)

    assert calls == [
        {"profile": "real", "refresh": False, "emit_metrics": True, "dependencies": True}
    ]


def test_export_sync_entrypoint_can_refresh_exports(monkeypatch):
    calls = []
    monkeypatch.setattr(deployments, "ExportSyncFlow", lambda: _FakeFlow(calls))

    _call_entrypoint(deployments.export_sync, profile="real", refresh=True)

    assert calls[0]["refresh"] is True


def test_schema_evolution_entrypoint_runs_ddl_evolution(monkeypatch):
    calls = []
    prefect_logs = []

    class _FakePrefectLogger:
        def log(self, level, message):
            prefect_logs.append((level, message))

    def _run_evolution(dry_run=False):
        ddl_evolution.logger.info("[DRY-RUN] Manual change on silver.sample: DROP COLUMN old")
        calls.append(dry_run)
        return {"manual_planned": 2}

    monkeypatch.setattr(deployments, "get_run_logger", lambda: _FakePrefectLogger())
    monkeypatch.setattr(
        ddl_evolution,
        "run",
        _run_evolution,
    )

    result = _call_entrypoint(deployments.schema_evolution, dry_run=True)

    assert calls == [True]
    assert result == {"manual_planned": 2}
    assert prefect_logs == [
        (20, "[DRY-RUN] Manual change on silver.sample: DROP COLUMN old")
    ]

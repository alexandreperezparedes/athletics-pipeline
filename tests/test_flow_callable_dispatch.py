import argparse

from src.orchestration.flows.adr.etl import AdrFlow
from src.orchestration.flows.athletes.etl import AthletesFlow
from src.orchestration.flows.export_sync.etl import ExportSyncFlow
from src.orchestration.flows.jumps.etl import AdrJumpsFlow, ChronojumpJumpsFlow, JumpsFlow
from src.orchestration.flows.rfea_ranking.etl import RfeaRankingFlow
from src.orchestration.flows.sprint_trials.etl import SprintTrialsFlow
from src.orchestration.flows.chronojump.etl import ChronojumpFlow


def _assert_handler_uses_run(monkeypatch, flow, args):
    calls = []

    def fake_run(**kwargs):
        calls.append(kwargs)
        return {"ok": True}

    def forbidden_call(self, **kwargs):
        raise AssertionError("handler called flow callable")

    monkeypatch.setattr(type(flow), "__call__", forbidden_call)
    monkeypatch.setattr(flow, "run", fake_run)

    assert flow._run_from_args(args) == 0
    assert len(calls) == 1


def _assert_handler_passes_dependencies_flag(monkeypatch, flow, args, expected):
    calls = []

    def fake_run(**kwargs):
        calls.append(kwargs)
        return {"ok": True}

    monkeypatch.setattr(flow, "run", fake_run)

    assert flow._run_from_args(args) == 0
    assert calls[0]["dependencies"] is expected


def test_athletes_handler_uses_run(monkeypatch):
    _assert_handler_uses_run(
        monkeypatch,
        AthletesFlow(),
        argparse.Namespace(layers=["silver"], date=None, export=False, dependencies=True),
    )


def test_athletes_handler_passes_no_dependencies(monkeypatch):
    _assert_handler_passes_dependencies_flag(
        monkeypatch,
        AthletesFlow(),
        argparse.Namespace(layers=["silver"], date=None, export=False, dependencies=False),
        False,
    )


def test_sprint_trials_handler_uses_run(monkeypatch):
    _assert_handler_uses_run(
        monkeypatch,
        SprintTrialsFlow(),
        argparse.Namespace(layers=["gold"], date=None, export=False, dependencies=True),
    )


def test_adr_handler_uses_run(monkeypatch):
    _assert_handler_uses_run(
        monkeypatch,
        AdrFlow(),
        argparse.Namespace(
            collections=["encoder_sessions"],
            layers=["gold"],
            date=None,
            user=None,
            password=None,
            export=False,
            dependencies=True,
        ),
    )


def test_rfea_handler_uses_run(monkeypatch):
    _assert_handler_uses_run(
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
            dependencies=True,
        ),
    )


def test_export_sync_handler_uses_run(monkeypatch):
    _assert_handler_uses_run(
        monkeypatch,
        ExportSyncFlow(),
        argparse.Namespace(profile="real", refresh=True, dependencies=True),
    )


def test_chronojump_handler_uses_run(monkeypatch):
    _assert_handler_uses_run(
        monkeypatch,
        ChronojumpFlow(),
        argparse.Namespace(
            layers=["bronze"],
            mode="incremental",
            source_path="chronojump.db",
            source_strategy="snapshot_file",
            date=None,
            export=False,
            dependencies=True,
        ),
    )


def test_adr_jumps_handler_passes_credentials(monkeypatch):
    calls = []
    flow = AdrJumpsFlow()
    monkeypatch.setattr(flow, "run", lambda **kwargs: calls.append(kwargs))

    assert flow._run_from_args(
        argparse.Namespace(
            layers=["silver"],
            date="20260102",
            user="adr-user",
            password="adr-password",
        )
    ) == 0

    assert calls == [
        {
            "layers": ["silver"],
            "date": "20260102",
            "user": "adr-user",
            "password": "adr-password",
        }
    ]


def test_chronojump_jumps_handler_passes_date(monkeypatch):
    calls = []
    flow = ChronojumpJumpsFlow()
    monkeypatch.setattr(flow, "run", lambda **kwargs: calls.append(kwargs))

    assert flow._run_from_args(
        argparse.Namespace(
            layers=["silver"],
            mode="incremental",
            source_path="chronojump.db",
            source_strategy="snapshot_file",
            date="20260102",
        )
    ) == 0

    assert calls == [
        {
            "layers": ["silver"],
            "mode": "incremental",
            "source_path": "chronojump.db",
            "source_strategy": "snapshot_file",
            "date": "20260102",
        }
    ]


def test_jumps_handler_passes_adr_credentials(monkeypatch):
    calls = []
    flow = JumpsFlow()
    monkeypatch.setattr(flow, "run", lambda **kwargs: calls.append(kwargs))

    assert flow._run_from_args(
        argparse.Namespace(
            layers=["gold"],
            date="20260102",
            mode="incremental",
            source_path="chronojump.db",
            source_strategy="snapshot_file",
            user="adr-user",
            password="adr-password",
            export=True,
            dependencies=False,
        )
    ) == 0

    assert calls == [
        {
            "layers": ["gold"],
            "date": "20260102",
            "mode": "incremental",
            "source_path": "chronojump.db",
            "source_strategy": "snapshot_file",
            "user": "adr-user",
            "password": "adr-password",
            "export": True,
            "dependencies": False,
        }
    ]

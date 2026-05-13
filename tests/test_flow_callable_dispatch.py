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
        argparse.Namespace(
            collections=["encoder_sessions"],
            layers=["gold"],
            date=None,
            user=None,
            password=None,
            export=False,
        ),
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

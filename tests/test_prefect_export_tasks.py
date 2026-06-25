from pathlib import Path

from src.orchestration.flows.adr.etl import AdrFlow
from src.orchestration.flows.athletes.etl import AthletesFlow
from src.orchestration.flows.export_sync.etl import ExportSyncFlow
from src.orchestration.flows.rfea_ranking.etl import RfeaRankingFlow
from src.orchestration.flows.sprint_trials.etl import SprintTrialsFlow
from src.utils.config import config


class _FakeDataFrame:
    def isEmpty(self):
        return False


class _EmptyFakeDataFrame:
    def isEmpty(self):
        return True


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
    monkeypatch.setattr(
        "src.orchestration.flows.athletes.etl.JSONSink.run",
        lambda self, df, dest, partitions=None, **kwargs: writes.append(dest),
    )

    flow.run(layers=["gold"], export=True, export_profile="real", emit_metrics=False)

    assert writes == [str(tmp_path / "real" / "athletes.json")]


def test_sprint_trials_has_named_export_task():
    flow = SprintTrialsFlow()
    assert hasattr(flow, "task_export")


def test_sprint_trials_exports_trials_and_segments(monkeypatch):
    flow = SprintTrialsFlow()
    trials = _FakeDataFrame()
    segments = _FakeDataFrame()
    exports = []

    monkeypatch.setattr(flow, "task_gold", lambda source: {
        "trials": trials,
        "segments": segments,
    })
    monkeypatch.setattr(
        "src.orchestration.flows.sprint_trials.etl.config.get_spark",
        lambda: type("_Spark", (), {"table": lambda self, name: object()})(),
    )
    monkeypatch.setattr(
        flow,
        "task_export",
        lambda df, filename, profile: exports.append((df, filename, profile)),
    )

    flow.run(
        layers=["gold"],
        export=True,
        export_profile="real",
        emit_metrics=False,
        dependencies=False,
    )

    assert exports == [
        (trials, "sprint_trials.json", "real"),
        (segments, "sprint_segments.json", "real"),
    ]


def test_sprint_trials_exports_empty_outputs_to_replace_stale_files(monkeypatch):
    flow = SprintTrialsFlow()
    trials = _EmptyFakeDataFrame()
    segments = _EmptyFakeDataFrame()
    exports = []

    monkeypatch.setattr(
        flow,
        "task_gold",
        lambda source: {"trials": trials, "segments": segments},
    )
    monkeypatch.setattr(
        "src.orchestration.flows.sprint_trials.etl.config.get_spark",
        lambda: type("_Spark", (), {"table": lambda self, name: object()})(),
    )
    monkeypatch.setattr(
        flow,
        "task_export",
        lambda df, filename, profile: exports.append(filename),
    )

    flow.run(
        layers=["gold"],
        export=True,
        emit_metrics=False,
        dependencies=False,
    )

    assert exports == ["sprint_trials.json", "sprint_segments.json"]


def test_adr_has_named_export_task():
    flow = AdrFlow()
    assert hasattr(flow, "task_export")


def test_rfea_has_named_export_task():
    flow = RfeaRankingFlow()
    assert hasattr(flow, "task_export")


def test_export_sync_has_named_sync_task():
    flow = ExportSyncFlow()
    assert hasattr(flow, "task_sync")

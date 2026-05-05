import argparse
from pathlib import Path

from src.orchestration.flows.rfea_ranking import etl as rfea_etl
from src.orchestration.flows.rfea_ranking.etl import RfeaRankingFlow


def test_rfea_flow_registered_in_cli_registry():
    from src.orchestration.flows import _REGISTRY

    names = [flow.name for flow in _REGISTRY]
    assert "rfea_ranking" in names


def test_rfea_flow_cli_parses_new_flags(monkeypatch):
    flow = RfeaRankingFlow()
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="flow")
    flow.add_subparser(sub)
    args = parser.parse_args(
        [
            "rfea-ranking",
            "--mode",
            "season",
            "--season",
            "2025,2024",
            "--discovery-mode",
            "ranking",
            "--page-size",
            "4000",
            "--max-pages-per-scope",
            "10",
            "--include-foreign",
            "--all-modes",
        ]
    )

    captured = {}

    def fake_run(**kwargs):
        captured.update(kwargs)
        return {"bronze": None, "silver": None, "gold": None}

    monkeypatch.setattr(flow, "run", fake_run)
    code = flow._run_from_args(args)
    assert code == 0
    assert captured["mode"] == "season"
    assert captured["seasons"] == ["2025", "2024"]
    assert captured["discovery_mode"] == "ranking"
    assert captured["page_size"] == 4000
    assert captured["max_pages_per_scope"] == 10
    assert captured["include_foreign"] is True
    assert captured["all_modes"] is True


def test_rfea_flow_cli_default_includes_foreign(monkeypatch):
    flow = RfeaRankingFlow()
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="flow")
    flow.add_subparser(sub)
    args = parser.parse_args(["rfea-ranking", "--mode", "season", "--season", "2025"])

    captured = {}

    def fake_run(**kwargs):
        captured.update(kwargs)
        return {"bronze": None, "silver": None, "gold": None}

    monkeypatch.setattr(flow, "run", fake_run)
    code = flow._run_from_args(args)
    assert code == 0
    assert captured["include_foreign"] is True


def test_rfea_flow_cli_parses_resume_flag(monkeypatch):
    flow = RfeaRankingFlow()
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="flow")
    flow.add_subparser(sub)
    args = parser.parse_args(["rfea-ranking", "--mode", "season", "--season", "2025", "--resume"])

    captured = {}

    def fake_run(**kwargs):
        captured.update(kwargs)
        return {"bronze": None, "silver": None, "gold": None}

    monkeypatch.setattr(flow, "run", fake_run)
    code = flow._run_from_args(args)
    assert code == 0
    assert captured["resume"] is True


def test_ingest_writes_failure_ledger_when_present(monkeypatch, tmp_path: Path):
    flow = RfeaRankingFlow()

    class FakeConnector:
        def run(self, *args, **kwargs):
            return [{"athlete_id": "A1", "MARCA": "6.60"}]

        def get_failures(self):
            return [{"stage": "fetch_page", "status_code": 403, "endpoint": "x"}]

        def get_run_status(self):
            return {"last_success_scope_key": "", "last_success_page": 0, "stopped_on_ban": False, "stop_reason": ""}

    writes = []

    class FakeSink:
        def run(self, records, dest, partitions=None):
            writes.append((records, dest, partitions))
            return str(dest)

    monkeypatch.setattr("src.orchestration.flows.rfea_ranking.etl.RfeaRankingConnector", lambda: FakeConnector())
    monkeypatch.setattr("src.orchestration.flows.rfea_ranking.etl.JSONSink", lambda: FakeSink())
    monkeypatch.setattr("src.orchestration.flows.rfea_ranking.etl._bronze_entity_dir", lambda: str(tmp_path / "rfea_ranking"))
    monkeypatch.setitem(rfea_etl.config.paths, "bronze", str(tmp_path))

    flow._ingest(mode="season", seasons=["2025"])

    assert len(writes) == 2
    assert "rfea_ranking" in writes[0][1]
    assert "rfea_ranking_failures" in writes[1][1]


def test_ingest_passes_resume_checkpoint_to_connector(monkeypatch, tmp_path: Path):
    flow = RfeaRankingFlow()
    captured = {}

    class FakeConnector:
        def run(self, *args, **kwargs):
            captured.update(kwargs)
            return []

        def get_failures(self):
            return []

        def get_run_status(self):
            return {"last_success_scope_key": "abc", "last_success_page": 7}

    class FakeSink:
        def run(self, records, dest, partitions=None):
            return str(dest)

    monkeypatch.setattr("src.orchestration.flows.rfea_ranking.etl.RfeaRankingConnector", lambda: FakeConnector())
    monkeypatch.setattr("src.orchestration.flows.rfea_ranking.etl.JSONSink", lambda: FakeSink())
    monkeypatch.setattr("src.orchestration.flows.rfea_ranking.etl._bronze_entity_dir", lambda: str(tmp_path / "rfea_ranking"))
    monkeypatch.setitem(rfea_etl.config.paths, "bronze", str(tmp_path))

    state_dir = tmp_path / "rfea_ranking_state"
    state_dir.mkdir(parents=True)
    (state_dir / "latest.json").write_text('{"last_success_scope_key":"scope-1","last_success_page":4}', encoding="utf-8")

    flow._ingest(mode="season", seasons=["2025"], resume=True)

    assert captured["resume_scope_key"] == "scope-1"
    assert captured["resume_page"] == 4

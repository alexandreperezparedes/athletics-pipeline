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
    monkeypatch.setattr(
        "src.orchestration.flows.sprint_trials.etl.config.get_spark",
        lambda: spark,
    )

    flow.run(layers=["silver", "gold"], emit_metrics=False)

    assert spark.tables == ["silver.sprint_trials"]
    assert calls == ["table:silver.sprint_trials"]


def test_adr_gold_reads_persisted_silver_even_after_silver(monkeypatch):
    spark = _FakeSpark()
    flow = AdrFlow()
    calls = []

    monkeypatch.setattr(flow, "task_silver", lambda collection, date: "same-run-silver")
    monkeypatch.setattr(
        flow,
        "task_gold",
        lambda source, collection: calls.append((source, collection)) or "gold",
    )
    monkeypatch.setattr(
        "src.orchestration.flows.adr.etl.config.get_spark",
        lambda: spark,
    )

    flow.run(collections=["encoder_sessions"], layers=["silver", "gold"], emit_metrics=False)

    assert spark.tables == ["silver.adr_encoder_sessions"]
    assert calls == [("table:silver.adr_encoder_sessions", "encoder_sessions")]


def test_rfea_gold_reads_persisted_silver_even_after_silver(monkeypatch):
    spark = _FakeSpark()
    flow = RfeaRankingFlow()
    calls = []

    monkeypatch.setattr(flow, "task_silver", lambda date: "same-run-silver")
    monkeypatch.setattr(flow, "task_gold", lambda source: calls.append(source) or "gold")
    monkeypatch.setattr(
        "src.orchestration.flows.rfea_ranking.etl.config.get_spark",
        lambda: spark,
    )

    flow.run(layers=["silver", "gold"], emit_metrics=False)

    assert spark.tables == ["silver.rfea_ranking"]
    assert calls == ["table:silver.rfea_ranking"]

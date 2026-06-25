from src.orchestration.flows.jumps import etl as jumps


class _FakeFlow:
    def __init__(self, name, calls):
        self.name = name
        self.calls = calls

    def run(self, **kwargs):
        self.calls.append((self.name, kwargs))
        return {self.name: True}


def _install_fake_children(monkeypatch, calls):
    monkeypatch.setattr(jumps, "AdrJumpsFlow", lambda: _FakeFlow("adr", calls))
    monkeypatch.setattr(jumps, "ChronojumpJumpsFlow", lambda: _FakeFlow("chronojump", calls))
    monkeypatch.setattr(jumps, "JumpTypesFlow", lambda: _FakeFlow("types", calls))
    monkeypatch.setattr(jumps, "JumpResultsFlow", lambda: _FakeFlow("results", calls))


def test_jumps_flow_runs_sources_before_use_case_outputs(monkeypatch):
    calls = []
    _install_fake_children(monkeypatch, calls)

    result = jumps.JumpsFlow().run(
        mode="incremental",
        source_path="chronojump.db",
        user="adr-user",
        password="adr-password",
        date="20260102",
        export=True,
        emit_metrics=False,
    )

    assert [name for name, _ in calls] == ["adr", "chronojump", "types", "results"]
    assert calls[0][1]["user"] == "adr-user"
    assert calls[0][1]["password"] == "adr-password"
    assert calls[0][1]["date"] == "20260102"
    assert calls[1][1]["mode"] == "incremental"
    assert calls[1][1]["source_path"] == "chronojump.db"
    assert calls[2][1]["export"] is True
    assert calls[3][1]["export"] is True
    assert set(result) == {"adr", "chronojump", "jump_types", "jump_results"}


def test_jumps_flow_can_build_use_case_outputs_from_existing_silver(monkeypatch):
    calls = []
    _install_fake_children(monkeypatch, calls)

    result = jumps.JumpsFlow().run(dependencies=False, emit_metrics=False)

    assert [name for name, _ in calls] == ["types", "results"]
    assert set(result) == {"jump_types", "jump_results"}


def test_jumps_flow_gold_layer_skips_source_ingestion(monkeypatch):
    calls = []
    _install_fake_children(monkeypatch, calls)

    result = jumps.JumpsFlow().run(layers=["gold"], emit_metrics=False)

    assert [name for name, _ in calls] == ["types", "results"]
    assert set(result) == {"jump_types", "jump_results"}


def test_jumps_flow_source_layers_skip_use_case_outputs(monkeypatch):
    calls = []
    _install_fake_children(monkeypatch, calls)

    result = jumps.JumpsFlow().run(layers=["bronze", "silver"], emit_metrics=False)

    assert [name for name, _ in calls] == ["adr", "chronojump"]
    assert set(result) == {"adr", "chronojump"}


def test_jump_types_flow_writes_one_shared_mapping(monkeypatch):
    writes = []
    monkeypatch.setattr(jumps.config, "get_spark", lambda: object())
    monkeypatch.setattr(jumps, "jump_types_dataframe", lambda _spark: "types")
    monkeypatch.setattr(jumps, "jump_type_mapping_dataframe", lambda _spark: "mapping")
    monkeypatch.setattr(
        jumps,
        "write_mapping_dimension",
        lambda mapping, table: writes.append((mapping, table)),
    )
    monkeypatch.setattr(jumps, "DeltaSink", lambda: _FakeSink(writes))

    result = jumps.JumpTypesFlow().run(emit_metrics=False)

    assert writes[0] == ("mapping", "silver.jump_type_mappings")
    assert result["silver"] == "mapping"


class _FakeSink:
    def __init__(self, writes):
        self.writes = writes

    def run(self, df, table, mode):
        self.writes.append((df, table, mode))


def test_source_jump_flows_stop_at_silver(monkeypatch):
    calls = []
    monkeypatch.setattr(jumps, "AdrFlow", lambda: _FakeFlow("adr-base", calls))
    monkeypatch.setattr(jumps, "ChronojumpFlow", lambda: _FakeFlow("chronojump-base", calls))

    jumps.AdrJumpsFlow().run(emit_metrics=False)
    jumps.ChronojumpJumpsFlow().run(emit_metrics=False)

    assert calls[0][1]["collections"] == ["jumping_sessions"]
    assert calls[0][1]["layers"] == ["bronze", "silver"]
    assert calls[1][1]["layers"] == ["bronze", "silver"]

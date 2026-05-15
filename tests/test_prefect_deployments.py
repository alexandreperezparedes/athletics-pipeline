from src.orchestration import prefect_deployments as deployments


def test_deployment_entrypoints_load_as_prefect_flows():
    from prefect.flows import Flow, load_flow_from_entrypoint

    expected_names = {
        "src/orchestration/prefect_deployments.py:athletes": "athletes",
        "src/orchestration/prefect_deployments.py:sprint_trials": "sprint-trials",
        "src/orchestration/prefect_deployments.py:adr": "adr",
        "src/orchestration/prefect_deployments.py:rfea_ranking": "rfea-ranking",
        "src/orchestration/prefect_deployments.py:export_sync": "export-sync",
    }

    for entrypoint, name in expected_names.items():
        loaded_flow = load_flow_from_entrypoint(entrypoint)
        assert isinstance(loaded_flow, Flow)
        assert loaded_flow.name == name


class _FakeFlow:
    def __init__(self, calls):
        self.calls = calls

    def __call__(self, **kwargs):
        self.calls.append(kwargs)
        return {"kwargs": kwargs}


def _call_entrypoint(entrypoint, **kwargs):
    return entrypoint.fn(**kwargs)


def test_athletes_entrypoint_calls_flow_callable(monkeypatch):
    calls = []
    monkeypatch.setattr(deployments, "AthletesFlow", lambda: _FakeFlow(calls))

    _call_entrypoint(
        deployments.athletes,
        layers=["silver"], date="20250101", export=True, emit_metrics=False
    )

    assert calls == [
        {
            "layers": ["silver"],
            "date": "20250101",
            "export": True,
            "export_profile": "real",
            "emit_metrics": False,
        }
    ]


def test_sprint_trials_entrypoint_defaults_real_export(monkeypatch):
    calls = []
    monkeypatch.setattr(deployments, "SprintTrialsFlow", lambda: _FakeFlow(calls))

    _call_entrypoint(deployments.sprint_trials, layers=["gold"], export=True)

    assert calls[0]["export_profile"] == "real"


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


def test_rfea_entrypoint_passes_resume_parameters(monkeypatch):
    calls = []
    monkeypatch.setattr(deployments, "RfeaRankingFlow", lambda: _FakeFlow(calls))

    _call_entrypoint(
        deployments.rfea_ranking,
        layers=["bronze"], seasons=["2025"], resume=True, reuse_filters=True
    )

    assert calls[0]["seasons"] == ["2025"]
    assert calls[0]["resume"] is True
    assert calls[0]["reuse_filters"] is True


def test_export_sync_entrypoint_defaults_real_profile(monkeypatch):
    calls = []
    monkeypatch.setattr(deployments, "ExportSyncFlow", lambda: _FakeFlow(calls))

    _call_entrypoint(deployments.export_sync)

    assert calls == [{"profile": "real", "emit_metrics": True}]

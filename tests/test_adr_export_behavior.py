"""Tests for ADR export logging and skip behavior."""

from src.orchestration.flows.adr.etl import AdrFlow
from src.utils.config import config


class _FakeDataFrame:
    def isEmpty(self):
        return False


def test_adr_export_skips_unmapped_collections_and_summarizes(monkeypatch, tmp_path):
    from src.orchestration.flows.adr import etl as adr_etl

    profile_root = tmp_path / "data" / "export" / "real"
    monkeypatch.setattr(
        config,
        "_pipeline_config",
        {
            "export_profile": "real",
            "exports": {"real": str(profile_root)},
            "paths": {},
        },
    )

    flow = AdrFlow()
    fake_df = _FakeDataFrame()
    exported_paths = []
    messages = []

    class FakeExercisesFlow:
        def run(self, **kwargs):
            assert kwargs == {
                "export": True,
                "export_profile": None,
                "emit_metrics": False,
                "dependencies": False,
            }
            exported_paths.append(str(profile_root / "exercises.json"))

    class FakeSpark:
        def table(self, _name):
            return fake_df

    monkeypatch.setattr(adr_etl, "ExercisesFlow", FakeExercisesFlow)
    monkeypatch.setattr(adr_etl.config, "get_spark", lambda: FakeSpark())
    monkeypatch.setattr(flow, "task_silver", lambda collection, date: fake_df)
    monkeypatch.setattr(flow, "task_gold", lambda source, collection: fake_df)
    monkeypatch.setattr(
        "src.orchestration.flows.adr.etl.JSONSink.run",
        lambda self, df, dest, partitions=None, **kwargs: exported_paths.append(dest),
    )
    monkeypatch.setattr("src.orchestration.flows.adr.etl.logger.info", lambda message: messages.append(message))

    flow.run(collections=["encoder_sessions", "progress"], layers=["silver", "gold"], export=True)

    assert exported_paths == [
        str(profile_root / "exercises.json"),
        str(profile_root / "adr_encoder.json"),
    ]
    assert any("[progress] export skipped: no canonical export mapping" in message for message in messages)
    assert any("[adr] export summary: exported=['encoder_sessions'] skipped=['progress']" in message for message in messages)


def test_adr_credentials_use_uppercase_env_only(monkeypatch):
    from src.orchestration.flows.adr import etl as adr_etl

    flow = AdrFlow()
    captured = []
    requested_keys = []

    env_values = {
        "ADR_USER": "upper-user",
        "ADR_PASSWORD": "upper-pass",
        "adr_user": "legacy-user",
        "adr_password": "legacy-pass",
    }

    def fake_env_get(key, default=""):
        requested_keys.append(key)
        return env_values.get(key, default)

    monkeypatch.setattr(adr_etl.os.environ, "get", fake_env_get)

    monkeypatch.setattr(
        flow,
        "task_bronze",
        lambda collection, user, password: captured.append((collection, user, password)),
    )

    flow.run(collections=["encoder_sessions"], layers=["bronze"])

    assert captured == [("encoder_sessions", "upper-user", "upper-pass")]

    captured.clear()
    requested_keys.clear()
    env_values["ADR_USER"] = ""
    env_values["ADR_PASSWORD"] = ""

    flow.run(collections=["encoder_sessions"], layers=["bronze"])

    assert captured == [("encoder_sessions", "", "")]
    assert "adr_user" not in requested_keys
    assert "adr_password" not in requested_keys


def test_adr_default_collections_exclude_jump_sessions(monkeypatch):
    flow = AdrFlow()
    captured = []

    monkeypatch.setattr(
        flow,
        "task_bronze",
        lambda collection, user, password: captured.append(collection),
    )

    flow.run(layers=["bronze"], emit_metrics=False, dependencies=False)

    assert captured == ["encoder_sessions", "progress", "velocity_profiles"]


def test_encoder_gold_initializes_exercise_dimension_first(monkeypatch):
    from src.orchestration.flows.adr import etl as adr_etl

    calls = []

    class FakeSpark:
        def table(self, name):
            calls.append(("table", name))
            return _FakeDataFrame()

    class FakeExercisesFlow:
        def run(self, **kwargs):
            calls.append(("exercises", kwargs))

    monkeypatch.setattr(adr_etl, "ExercisesFlow", FakeExercisesFlow)
    monkeypatch.setattr(adr_etl.config, "get_spark", lambda: FakeSpark())

    flow = AdrFlow()
    monkeypatch.setattr(
        flow,
        "task_gold",
        lambda source, collection: calls.append(("gold", collection)) or source,
    )

    flow.run(
        collections=["encoder_sessions"],
        layers=["gold"],
        emit_metrics=False,
        dependencies=False,
    )

    assert calls == [
        ("exercises", {"emit_metrics": False, "dependencies": False}),
        ("table", "silver.adr_encoder_sessions"),
        ("gold", "encoder_sessions"),
    ]

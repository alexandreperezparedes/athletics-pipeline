"""Tests for ADR export logging and skip behavior."""

from src.orchestration.flows.adr.etl import AdrFlow
from src.utils.config import config


class _FakeDataFrame:
    def isEmpty(self):
        return False


def test_adr_export_skips_unmapped_collections_and_summarizes(monkeypatch, tmp_path):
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

    monkeypatch.setattr(flow, "task_silver", lambda collection, date: fake_df)
    monkeypatch.setattr(flow, "task_gold", lambda source, collection: fake_df)
    monkeypatch.setattr(
        "src.orchestration.flows.adr.etl.JSONSink.run",
        lambda self, df, dest, partitions=None, **kwargs: exported_paths.append(dest),
    )
    monkeypatch.setattr("src.orchestration.flows.adr.etl.logger.info", lambda message: messages.append(message))

    flow.run(collections=["encoder_sessions", "progress"], layers=["silver", "gold"], export=True)

    assert exported_paths == [str(profile_root / "adr_encoder.json")]
    assert any("[progress] export skipped: no canonical export mapping" in message for message in messages)
    assert any("[adr] export summary: exported=['encoder_sessions'] skipped=['progress']" in message for message in messages)

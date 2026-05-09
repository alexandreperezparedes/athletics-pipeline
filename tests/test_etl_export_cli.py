"""Tests for ETL export CLI options."""

import argparse
from pathlib import Path

from src.orchestration.flows.adr import etl as adr_etl
from src.orchestration.flows.athletes.etl import AthletesFlow
from src.orchestration.flows.athletes import etl as athletes_etl
from src.orchestration.flows.adr.etl import AdrFlow
from src.orchestration.flows.sprint_trials.etl import SprintTrialsFlow
from src.orchestration.flows.sprint_trials import etl as sprint_trials_etl


def _parser_option_strings(flow, command_name: str):
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="cmd", required=True)
    flow.add_subparser(sub)
    return sub.choices[command_name]._option_string_actions


class TestEtlExportCli:
    def test_athletes_export_has_no_profile_option(self):
        options = _parser_option_strings(AthletesFlow(), "athletes")
        assert "--export-profile" not in options

    def test_sprint_trials_export_has_no_profile_option(self):
        options = _parser_option_strings(SprintTrialsFlow(), "sprint-trials")
        assert "--export-profile" not in options

    def test_adr_export_has_no_profile_option(self):
        options = _parser_option_strings(AdrFlow(), "adr")
        assert "--export-profile" not in options


class TestEtlExportDestinations:
    def _set_config(self, monkeypatch, module, export_root: Path):
        monkeypatch.setattr(
            module.config,
            "_pipeline_config",
            {
                "export_profile": "real",
                "exports": {"real": str(export_root)},
                "paths": {},
            },
        )

    def test_athletes_export_destination_is_flat(self, tmp_path, monkeypatch):
        export_root = tmp_path / "data" / "export" / "real"
        self._set_config(monkeypatch, athletes_etl, export_root)

        assert AthletesFlow.resolve_export_destination("athletes.json") == str(export_root / "athletes.json")

    def test_sprint_trials_export_destination_is_flat(self, tmp_path, monkeypatch):
        export_root = tmp_path / "data" / "export" / "real"
        self._set_config(monkeypatch, sprint_trials_etl, export_root)

        assert SprintTrialsFlow.resolve_export_destination("sprint_trials.json") == str(export_root / "sprint_trials.json")

    def test_adr_export_destination_uses_collection_specific_filename(self, tmp_path, monkeypatch):
        export_root = tmp_path / "data" / "export" / "real"
        self._set_config(monkeypatch, adr_etl, export_root)

        assert AdrFlow.resolve_export_destination("adr_encoder.json") == str(export_root / "adr_encoder.json")
        assert AdrFlow.resolve_export_destination("adr_jumping.json") == str(export_root / "adr_jumping.json")

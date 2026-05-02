"""Tests for ETL export CLI options."""

import argparse

from src.orchestration.flows.athletes.etl import AthletesFlow
from src.orchestration.flows.adr.etl import AdrFlow
from src.orchestration.flows.sprint_trials.etl import SprintTrialsFlow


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

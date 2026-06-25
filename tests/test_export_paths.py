"""Tests for shared export destination resolution."""

from pathlib import Path

import pytest

from src.orchestration.core.base_flow import (
    EXPORT_FILENAMES,
    BaseFlow,
)
from src.utils.config import config


class TestResolveExportDestination:
    def test_resolves_canonical_filename_under_active_profile(self, monkeypatch, tmp_path):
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

        result = BaseFlow.resolve_export_destination(EXPORT_FILENAMES["athletes"])

        assert result == str(profile_root / "athletes.json")

    def test_rejects_non_canonical_filename(self, monkeypatch, tmp_path):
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

        with pytest.raises(ValueError) as exc_info:
            BaseFlow.resolve_export_destination("not-canonical.json")

        assert "not-canonical.json" in str(exc_info.value)

    def test_uses_explicit_profile_when_provided(self, monkeypatch, tmp_path):
        real_root = tmp_path / "data" / "export" / "real"
        sample_root = tmp_path / "data" / "export" / "sample"
        monkeypatch.setattr(
            config,
            "_pipeline_config",
            {
                "export_profile": "real",
                "exports": {"real": str(real_root), "sample": str(sample_root)},
                "paths": {},
            },
        )

        result = BaseFlow.resolve_export_destination(EXPORT_FILENAMES["sprint_trials"], profile="sample")

        assert result == str(sample_root / "sprint_trials.json")

    def test_resolves_relative_export_dir_from_project_root(self, monkeypatch, tmp_path):
        repo_root = tmp_path / "repo"
        profile_root = Path("data") / "export" / "real"
        off_root = tmp_path / "elsewhere"
        off_root.mkdir()
        monkeypatch.setattr(
            config,
            "_pipeline_config",
            {
                "export_profile": "real",
                "exports": {"real": str(profile_root)},
                "paths": {},
            },
        )
        monkeypatch.chdir(off_root)
        monkeypatch.setattr("src.orchestration.core.base_flow._project_root", lambda: repo_root)

        result = BaseFlow.resolve_export_destination(EXPORT_FILENAMES["athletes"])

        assert result == str(repo_root / profile_root / "athletes.json")

class TestAdrExportFilenameKeys:
    def test_encoder_sessions_maps_to_adr_encoder(self):
        assert EXPORT_FILENAMES["encoder_sessions"] == "adr_encoder.json"

    def test_exercises_maps_to_exercises_json(self):
        assert EXPORT_FILENAMES["exercises"] == "exercises.json"

    def test_jumping_sessions_source_specific_export_is_retired(self):
        assert "jumping_sessions" not in EXPORT_FILENAMES


def test_sprint_segments_has_canonical_export_filename():
    assert EXPORT_FILENAMES["sprint_segments"] == "sprint_segments.json"

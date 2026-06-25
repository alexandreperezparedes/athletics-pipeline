"""Tests for export sync flow."""

from pathlib import Path

import pytest

from src.orchestration.flows.export_sync import etl as export_sync

ExportSyncFlow = export_sync.ExportSyncFlow
_find_flat_export_file = export_sync._find_flat_export_file
SYNC_MAPPING = export_sync.SYNC_MAPPING


class TestFindFlatExportFile:
    def test_finds_flat_json_in_profile_root(self, tmp_path):
        profile_root = tmp_path / "data" / "sample"
        profile_root.mkdir(parents=True)
        (profile_root / "athletes.json").write_text('[{"id": 1}]', encoding="utf-8")

        result = _find_flat_export_file(str(profile_root), "athletes.json")

        assert result is not None
        assert result.endswith("athletes.json")

    def test_returns_none_when_flat_json_missing(self, tmp_path):
        profile_root = tmp_path / "data" / "sample"
        profile_root.mkdir(parents=True)

        result = _find_flat_export_file(str(profile_root), "athletes.json")

        assert result is None


class TestSyncMapping:
    """Test sync mapping constants."""

    def test_athletes_maps_to_athletes_json(self):
        """athletes entity should sync to athletes.json."""
        key = ("athletes", "athletes.json")
        assert SYNC_MAPPING[key] == "athletes.json"

    def test_sprint_trials_maps_to_sprint_trials_json(self):
        """sprint_trials entity should sync to sprint_trials.json."""
        key = ("sprint_trials", "sprint_trials.json")
        assert SYNC_MAPPING[key] == "sprint_trials.json"

    def test_sprint_segments_maps_to_sprint_segments_json(self):
        key = ("sprint_segments", "sprint_segments.json")
        assert SYNC_MAPPING[key] == "sprint_segments.json"

    def test_adr_encoder_maps_to_adr_encoder_json(self):
        """adr/encoder_sessions should map to adr_encoder.json."""
        key = ("adr/encoder_sessions", "adr_encoder.json")
        assert SYNC_MAPPING[key] == "adr_encoder.json"

    def test_exercises_maps_to_exercises_json(self):
        key = ("exercises", "exercises.json")
        assert SYNC_MAPPING[key] == "exercises.json"

    def test_adr_jumping_export_is_retired(self):
        assert not any(key[0] == "adr/jumping_sessions" for key in SYNC_MAPPING)

    def test_rfea_ranking_maps_to_rfea_ranking_json(self):
        """rfea_ranking should map to rfea_ranking.json."""
        key = ("rfea_ranking", "rfea_ranking.json")
        assert SYNC_MAPPING[key] == "rfea_ranking.json"

    def test_chronojump_source_specific_export_is_retired(self):
        assert not any(key[0] == "chronojump_jump_results" for key in SYNC_MAPPING)

    def test_jump_types_maps_to_jump_types_json(self):
        key = ("jump_types", "jump_types.json")
        assert SYNC_MAPPING[key] == "jump_types.json"


class TestExportSyncFlowRun:
    """Test the full run method behavior."""

    def _seed_exports(self, profile_dir, entities):
        for file_name in entities:
            (profile_dir / file_name).write_text('[{"id": 1}]', encoding="utf-8")

    def _set_exports_config(self, monkeypatch, profile_dir):
        monkeypatch.setattr(
            export_sync.config,
            "_pipeline_config",
            {
                "export_profile": "sample",
                "exports": {"sample": str(profile_dir), "real": str(profile_dir)},
                "paths": {},
            },
        )

    def test_syncs_all_mapped_entities(self, tmp_path, monkeypatch):
        """Should attempt to sync all entities in SYNC_MAPPING."""
        profile_dir = tmp_path / "data" / "sample"
        profile_dir.mkdir(parents=True)
        self._seed_exports(
            profile_dir,
            [
                "athletes.json",
                "sprint_trials.json",
                "sprint_segments.json",
                "adr_encoder.json",
                "exercises.json",
                "adr_jumping.json",
                "chronojump_jump_results.json",
                "jump_results.json",
                "jump_types.json",
                "rfea_ranking.json",
            ],
        )
        monkeypatch.setattr(export_sync, "_project_root", lambda: tmp_path / "repo")
        self._set_exports_config(monkeypatch, profile_dir)

        flow = ExportSyncFlow()
        results = flow.run(profile="sample")

        assert "athletes" in results
        assert "sprint_trials" in results
        assert "sprint_segments" in results
        assert "adr/encoder_sessions" in results
        assert "exercises" in results
        assert "jump_results" in results
        assert "jump_types" in results
        assert "rfea_ranking" in results

    def test_fails_when_source_dir_missing(self, tmp_path, monkeypatch):
        """Should fail when export directory doesn't exist."""
        profile_dir = tmp_path / "data" / "real"
        monkeypatch.setattr(export_sync, "_project_root", lambda: tmp_path / "repo")
        self._set_exports_config(monkeypatch, profile_dir)

        flow = ExportSyncFlow()

        with pytest.raises(ValueError) as exc_info:
            flow.run(profile="real")

        assert "error" in str(exc_info.value).lower() or "not found" in str(exc_info.value).lower()

    def test_sync_writes_to_website_data(self, tmp_path, monkeypatch):
        """Sync should write files to website/data directory (implicitly tested via successful sync)."""
        profile_dir = tmp_path / "data" / "sample"
        profile_dir.mkdir(parents=True)
        self._seed_exports(
            profile_dir,
            [
                "athletes.json",
                "sprint_trials.json",
                "sprint_segments.json",
                "adr_encoder.json",
                "exercises.json",
                "adr_jumping.json",
                "chronojump_jump_results.json",
                "jump_results.json",
                "jump_types.json",
                "rfea_ranking.json",
            ],
        )
        monkeypatch.setattr(export_sync, "_project_root", lambda: tmp_path / "repo")
        self._set_exports_config(monkeypatch, profile_dir)

        flow = ExportSyncFlow()
        results = flow.run(profile="sample")

        assert len(results) == 8
        for entity_name in results:
            assert entity_name in [
                "athletes",
                "sprint_trials",
                "sprint_segments",
                "adr/encoder_sessions",
                "exercises",
                "jump_results",
                "jump_types",
                "rfea_ranking",
            ]

    def test_run_writes_to_repo_anchored_website_data_when_cwd_changes(self, tmp_path, monkeypatch):
        repo_root = tmp_path / "repo"
        profile_dir = repo_root / "data" / "sample"
        profile_dir.mkdir(parents=True)
        self._seed_exports(profile_dir, ["athletes.json"])

        off_root = tmp_path / "other_cwd"
        off_root.mkdir()
        monkeypatch.chdir(off_root)
        monkeypatch.setattr(export_sync, "_project_root", lambda: repo_root)
        self._set_exports_config(monkeypatch, profile_dir)
        monkeypatch.setattr(
            export_sync, "SYNC_MAPPING", {("athletes", "athletes.json"): "athletes.json"}
        )

        flow = ExportSyncFlow()
        results = flow.run(profile="sample")

        assert results["athletes"] == str(repo_root / "website" / "data" / "athletes.json")
        assert (repo_root / "website" / "data" / "athletes.json").exists()
        assert not (off_root / "website" / "data" / "athletes.json").exists()

    def test_run_resolves_relative_export_dir_from_project_root(self, tmp_path, monkeypatch):
        repo_root = tmp_path / "repo"
        profile_dir = repo_root / "data" / "export" / "sample"
        profile_dir.mkdir(parents=True)
        self._seed_exports(profile_dir, ["athletes.json"])

        off_root = tmp_path / "other_cwd"
        off_root.mkdir()
        monkeypatch.chdir(off_root)
        monkeypatch.setattr(export_sync, "_project_root", lambda: repo_root)
        monkeypatch.setattr(
            export_sync.config,
            "_pipeline_config",
            {
                "export_profile": "sample",
                "exports": {"sample": str(Path("data") / "export" / "sample")},
                "paths": {},
            },
        )
        monkeypatch.setattr(
            export_sync, "SYNC_MAPPING", {("athletes", "athletes.json"): "athletes.json"}
        )

        flow = ExportSyncFlow()
        results = flow.run(profile="sample")

        assert results["athletes"] == str(repo_root / "website" / "data" / "athletes.json")
        assert (repo_root / "website" / "data" / "athletes.json").exists()
        assert not (off_root / "website" / "data" / "athletes.json").exists()

    def test_run_export_sync_does_not_write_anything_if_one_source_missing(
        self, tmp_path, monkeypatch
    ):
        repo_root = tmp_path / "repo"
        profile_dir = repo_root / "data" / "sample"
        profile_dir.mkdir(parents=True)
        self._seed_exports(profile_dir, ["athletes.json"])

        monkeypatch.setattr(export_sync, "_project_root", lambda: repo_root)
        self._set_exports_config(monkeypatch, profile_dir)
        monkeypatch.setattr(
            export_sync,
            "SYNC_MAPPING",
            {
                ("athletes", "athletes.json"): "athletes.json",
                ("sprint_trials", "sprint_trials.json"): "sprint_trials.json",
            },
        )

        flow = ExportSyncFlow()

        with pytest.raises(ValueError):
            flow.run(profile="sample")

        assert not (repo_root / "website" / "data" / "athletes.json").exists()
        assert not (repo_root / "website" / "data" / "sprint_trials.json").exists()

    def test_run_does_not_leave_partial_outputs_when_a_write_fails(self, tmp_path, monkeypatch):
        repo_root = tmp_path / "repo"
        profile_dir = repo_root / "data" / "sample"
        profile_dir.mkdir(parents=True)
        self._seed_exports(profile_dir, ["athletes.json", "sprint_trials.json"])

        monkeypatch.setattr(export_sync, "_project_root", lambda: repo_root)
        self._set_exports_config(monkeypatch, profile_dir)
        monkeypatch.setattr(
            export_sync,
            "SYNC_MAPPING",
            {
                ("athletes", "athletes.json"): "athletes.json",
                ("sprint_trials", "sprint_trials.json"): "sprint_trials.json",
            },
        )

        original_copyfile = export_sync.shutil.copyfile
        call_count = {"value": 0}

        def boom_on_second_copyfile(*args, **kwargs):
            call_count["value"] += 1
            if call_count["value"] == 2:
                raise RuntimeError("simulated upload failure")
            return original_copyfile(*args, **kwargs)

        monkeypatch.setattr(export_sync.shutil, "copyfile", boom_on_second_copyfile)

        flow = ExportSyncFlow()

        with pytest.raises(RuntimeError):
            flow.run(profile="sample")

        website_dir = repo_root / "website" / "data"
        assert not (website_dir / "athletes.json").exists()
        assert not (website_dir / "sprint_trials.json").exists()

    def test_copies_source_bytes_without_transforming(self, tmp_path, monkeypatch):
        repo_root = tmp_path / "repo"
        profile_dir = repo_root / "data" / "sample"
        profile_dir.mkdir(parents=True)
        source_content = '{"id":1}\n{"id":2}\n'
        (profile_dir / "athletes.json").write_text(source_content, encoding="utf-8")

        monkeypatch.setattr(export_sync, "_project_root", lambda: repo_root)
        self._set_exports_config(monkeypatch, profile_dir)
        monkeypatch.setattr(
            export_sync, "SYNC_MAPPING", {("athletes", "athletes.json"): "athletes.json"}
        )

        flow = ExportSyncFlow()
        flow.run(profile="sample")

        target = repo_root / "website" / "data" / "athletes.json"
        assert target.read_text(encoding="utf-8") == source_content

    def test_run_refreshes_gold_exports_before_sync(self, monkeypatch):
        calls = []

        flow = ExportSyncFlow()
        monkeypatch.setattr(
            flow,
            "_refresh_gold_exports",
            lambda profile: calls.append(("refresh", profile)),
        )
        monkeypatch.setattr(
            flow,
            "task_sync",
            lambda profile: calls.append(("sync", profile)) or {"athletes": "ok"},
        )

        result = flow.run(profile="real", refresh=True, emit_metrics=False, dependencies=False)

        assert result == {"athletes": "ok"}
        assert calls == [("refresh", "real"), ("sync", "real")]

    def test_refresh_gold_exports_runs_exporters_for_mapped_gold_layers(self, monkeypatch):
        calls = []

        class FakeFlow:
            def __init__(self, name):
                self.name = name

            def run(self, **kwargs):
                calls.append((self.name, kwargs))

        monkeypatch.setattr(export_sync, "AthletesFlow", lambda: FakeFlow("athletes"))
        monkeypatch.setattr(export_sync, "SprintTrialsFlow", lambda: FakeFlow("sprint_trials"))
        monkeypatch.setattr(export_sync, "AdrFlow", lambda: FakeFlow("adr"))
        monkeypatch.setattr(export_sync, "JumpsFlow", lambda: FakeFlow("jumps"))
        monkeypatch.setattr(export_sync, "RfeaRankingFlow", lambda: FakeFlow("rfea_ranking"))

        ExportSyncFlow()._refresh_gold_exports(profile="real")

        assert calls == [
            (
                "athletes",
                {
                    "layers": ["gold"],
                    "export": True,
                    "export_profile": "real",
                    "emit_metrics": False,
                    "dependencies": False,
                },
            ),
            (
                "sprint_trials",
                {
                    "layers": ["gold"],
                    "export": True,
                    "export_profile": "real",
                    "emit_metrics": False,
                    "dependencies": False,
                },
            ),
            (
                "adr",
                {
                    "collections": ["encoder_sessions"],
                    "layers": ["gold"],
                    "export": True,
                    "export_profile": "real",
                    "emit_metrics": False,
                    "dependencies": False,
                },
            ),
            (
                "jumps",
                {
                    "layers": ["gold"],
                    "export": True,
                    "export_profile": "real",
                    "emit_metrics": False,
                    "dependencies": False,
                },
            ),
            (
                "rfea_ranking",
                {
                    "layers": ["gold"],
                    "export": True,
                    "export_profile": "real",
                    "emit_metrics": False,
                    "dependencies": False,
                },
            ),
        ]

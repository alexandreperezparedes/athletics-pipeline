"""Tests for export sync flow."""

import pytest

from src.orchestration.flows.export_sync import etl as export_sync

ExportSyncFlow = export_sync.ExportSyncFlow
_find_latest_date_dir = export_sync._find_latest_date_dir
_find_export_file = export_sync._find_export_file
SYNC_MAPPING = export_sync.SYNC_MAPPING


class TestFindLatestDateDir:
    """Test _find_latest_date_dir function."""

    def test_returns_latest_date_when_multiple_dirs_exist(self, tmp_path):
        """Should return the directory with the latest date partition."""
        base = tmp_path / "data"
        
        (base / "athletes" / "date=20251115").mkdir(parents=True)
        (base / "athletes" / "date=20251118").mkdir(parents=True)
        (base / "athletes" / "date=20251117").mkdir(parents=True)

        result = _find_latest_date_dir(str(base / "athletes"))

        assert result is not None
        assert "date=20251118" in result

    def test_returns_none_when_no_date_dirs(self, tmp_path):
        """Should return None when no date-partitioned dirs exist."""
        base = tmp_path / "data"
        (base / "athletes").mkdir(parents=True)

        result = _find_latest_date_dir(str(base / "athletes"))

        assert result is None

    def test_sorts_by_date_string_not_lexical(self, tmp_path):
        """Should sort by actual date value, not lexicographically."""
        base = tmp_path / "data"
        
        (base / "test" / "date=20250101").mkdir(parents=True)
        (base / "test" / "date=20251117").mkdir(parents=True)
        (base / "test" / "date=20241201").mkdir(parents=True)

        result = _find_latest_date_dir(str(base / "test"))

        assert result is not None
        assert "date=20251117" in result

    def test_returns_none_for_empty_directory(self, tmp_path):
        """Should return None when directory is empty."""
        base = tmp_path / "data"
        (base / "empty").mkdir(parents=True)

        result = _find_latest_date_dir(str(base / "empty"))

        assert result is None

    def test_returns_none_when_base_not_exists(self, tmp_path):
        """Should return None when base path doesn't exist."""
        result = _find_latest_date_dir(str(tmp_path / "nonexistent"))
        assert result is None


class TestFindExportFile:
    """Test _find_export_file function."""

    def test_finds_json_file_in_date_dir(self, tmp_path):
        """Should find _final.json file in the date partition."""
        date_dir = tmp_path / "date=20251117"
        date_dir.mkdir(parents=True)
        (date_dir / "sprint_trials_final.json").write_text('{"test": true}')

        result = _find_export_file(str(date_dir), "sprint_trials_final")

        assert result is not None
        assert "sprint_trials_final.json" in result

    def test_returns_none_when_no_final_json(self, tmp_path):
        """Should return None when no _final.json file exists."""
        date_dir = tmp_path / "date=20251117"
        date_dir.mkdir(parents=True)
        (date_dir / "other.json").write_text('{}')

        result = _find_export_file(str(date_dir), "sprint_trials_final")

        assert result is None


class TestSyncMapping:
    """Test sync mapping constants."""

    def test_athletes_maps_to_athletes_json(self):
        """athletes entity should sync to athletes.json."""
        key = ("athletes", "athletes_final")
        assert SYNC_MAPPING[key] == "athletes.json"

    def test_sprint_trials_maps_to_sprint_trials_json(self):
        """sprint_trials entity should sync to sprint_trials.json."""
        key = ("sprint_trials", "sprint_trials_final")
        assert SYNC_MAPPING[key] == "sprint_trials.json"

    def test_adr_encoder_maps_to_adr_encoder_json(self):
        """adr/encoder_sessions should map to adr_encoder.json."""
        key = ("adr/encoder_sessions", "encoder_sessions_final")
        assert SYNC_MAPPING[key] == "adr_encoder.json"

    def test_adr_jumping_maps_to_adr_jumping_json(self):
        """adr/jumping_sessions should map to adr_jumping.json."""
        key = ("adr/jumping_sessions", "jumping_sessions_final")
        assert SYNC_MAPPING[key] == "adr_jumping.json"


class TestExportSyncFlowRun:
    """Test the full run method behavior."""

    def _seed_exports(self, profile_dir, entities):
        for entity, pattern in entities:
            entity_dir = profile_dir / entity / "date=20251117"
            entity_dir.mkdir(parents=True)
            (entity_dir / f"{pattern}.json").write_text('[{"id": 1}]', encoding="utf-8")

    def test_syncs_all_mapped_entities(self, tmp_path, monkeypatch):
        """Should attempt to sync all entities in SYNC_MAPPING."""
        profile_dir = tmp_path / "data" / "sample"
        self._seed_exports(profile_dir, [
            ("athletes", "athletes_final"),
            ("sprint_trials", "sprint_trials_final"),
            ("adr/encoder_sessions", "encoder_sessions_final"),
            ("adr/jumping_sessions", "jumping_sessions_final"),
        ])
        monkeypatch.setattr(export_sync, "_project_root", lambda: tmp_path / "repo")
        monkeypatch.setattr(export_sync.config, "get_export_path", lambda e, profile: str(profile_dir / e))

        flow = ExportSyncFlow()
        results = flow.run(profile="sample")

        assert "athletes" in results
        assert "sprint_trials" in results
        assert "adr/encoder_sessions" in results
        assert "adr/jumping_sessions" in results

    def test_fails_when_source_dir_missing(self, tmp_path, monkeypatch):
        """Should fail when export directory doesn't exist."""
        profile_dir = tmp_path / "data" / "real"
        monkeypatch.setattr(export_sync, "_project_root", lambda: tmp_path / "repo")
        monkeypatch.setattr(export_sync.config, "get_export_path", lambda e, profile: str(profile_dir / e))

        flow = ExportSyncFlow()

        with pytest.raises(ValueError) as exc_info:
            flow.run(profile="real")

        assert "error" in str(exc_info.value).lower() or "not found" in str(exc_info.value).lower()

    def test_sync_writes_to_website_data(self, tmp_path, monkeypatch):
        """Sync should write files to website/data directory (implicitly tested via successful sync)."""
        profile_dir = tmp_path / "data" / "sample"
        self._seed_exports(profile_dir, [
            ("athletes", "athletes_final"),
            ("sprint_trials", "sprint_trials_final"),
            ("adr/encoder_sessions", "encoder_sessions_final"),
            ("adr/jumping_sessions", "jumping_sessions_final"),
        ])
        monkeypatch.setattr(export_sync, "_project_root", lambda: tmp_path / "repo")
        monkeypatch.setattr(export_sync.config, "get_export_path", lambda e, profile: str(profile_dir / e))

        flow = ExportSyncFlow()
        results = flow.run(profile="sample")

        assert len(results) == 4
        for entity_name in results:
            assert entity_name in ["athletes", "sprint_trials", "adr/encoder_sessions", "adr/jumping_sessions"]

    def test_run_writes_to_repo_anchored_website_data_when_cwd_changes(self, tmp_path, monkeypatch):
        repo_root = tmp_path / "repo"
        profile_dir = repo_root / "data" / "sample"
        self._seed_exports(profile_dir, [("athletes", "athletes_final")])

        off_root = tmp_path / "other_cwd"
        off_root.mkdir()
        monkeypatch.chdir(off_root)
        monkeypatch.setattr(export_sync, "_project_root", lambda: repo_root)
        monkeypatch.setattr(export_sync.config, "get_export_path", lambda e, profile: str(profile_dir / e))
        monkeypatch.setattr(export_sync, "SYNC_MAPPING", {("athletes", "athletes_final"): "athletes.json"})

        flow = ExportSyncFlow()
        results = flow.run(profile="sample")

        assert results["athletes"] == str(repo_root / "website" / "data" / "athletes.json")
        assert (repo_root / "website" / "data" / "athletes.json").exists()
        assert not (off_root / "website" / "data" / "athletes.json").exists()

    def test_run_export_sync_does_not_write_anything_if_one_source_missing(self, tmp_path, monkeypatch):
        repo_root = tmp_path / "repo"
        profile_dir = repo_root / "data" / "sample"
        self._seed_exports(profile_dir, [("athletes", "athletes_final")])

        monkeypatch.setattr(export_sync, "_project_root", lambda: repo_root)
        monkeypatch.setattr(export_sync.config, "get_export_path", lambda e, profile: str(profile_dir / e))
        monkeypatch.setattr(
            export_sync,
            "SYNC_MAPPING",
            {
                ("athletes", "athletes_final"): "athletes.json",
                ("sprint_trials", "sprint_trials_final"): "sprint_trials.json",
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
        self._seed_exports(profile_dir, [
            ("athletes", "athletes_final"),
            ("sprint_trials", "sprint_trials_final"),
        ])

        monkeypatch.setattr(export_sync, "_project_root", lambda: repo_root)
        monkeypatch.setattr(export_sync.config, "get_export_path", lambda e, profile: str(profile_dir / e))
        monkeypatch.setattr(
            export_sync,
            "SYNC_MAPPING",
            {
                ("athletes", "athletes_final"): "athletes.json",
                ("sprint_trials", "sprint_trials_final"): "sprint_trials.json",
            },
        )

        original_dump = export_sync.json.dump
        call_count = {"value": 0}

        def boom_on_second_dump(*args, **kwargs):
            call_count["value"] += 1
            if call_count["value"] == 2:
                raise RuntimeError("simulated upload failure")
            return original_dump(*args, **kwargs)

        monkeypatch.setattr(export_sync.json, "dump", boom_on_second_dump)

        flow = ExportSyncFlow()

        with pytest.raises(RuntimeError):
            flow.run(profile="sample")

        website_dir = repo_root / "website" / "data"
        assert not (website_dir / "athletes.json").exists()
        assert not (website_dir / "sprint_trials.json").exists()

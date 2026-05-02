"""Tests for export profile configuration and resolution."""
import os
import pytest
from pathlib import Path

from src.utils.config import config


class TestExportProfileConfig:
    """Test export profile configuration loading."""

    def test_export_profile_default_is_sample(self):
        """Default export_profile should be 'sample'."""
        assert config.export_profile == "sample"

    def test_exports_dict_has_sample_and_real(self):
        """exports dict should contain both 'sample' and 'real' profiles."""
        exports = config.exports
        assert "sample" in exports
        assert "real" in exports

    def test_exports_sample_points_to_website_data_sample(self):
        """sample export profile should point to website/data/sample."""
        exports = config.exports
        assert "website/data/sample" in exports["sample"]

    def test_exports_real_points_to_website_data_real(self):
        """real export profile should point to website/data/real."""
        exports = config.exports
        assert "website/data/real" in exports["real"]


class TestGetExportPath:
    """Test get_export_path method."""

    def test_get_export_path_with_no_profile_uses_default(self):
        """get_export_path with no profile argument should use export_profile."""
        path = config.get_export_path("sprint_trials")
        assert "website" in path and "data" in path and "sample" in path
        assert "sprint_trials" in path

    def test_get_export_path_with_explicit_sample_profile(self):
        """get_export_path with profile='sample' should resolve to sample directory."""
        path = config.get_export_path("sprint_trials", profile="sample")
        assert "website" in path and "data" in path and "sample" in path
        assert "sprint_trials" in path

    def test_get_export_path_with_explicit_real_profile(self):
        """get_export_path with profile='real' should resolve to real directory."""
        path = config.get_export_path("sprint_trials", profile="real")
        assert "website" in path and "data" in path and "real" in path
        assert "sprint_trials" in path

    def test_get_export_path_with_nested_entity_name(self):
        """get_export_path should handle nested entity names (e.g., adr/encoder_sessions)."""
        path = config.get_export_path("adr/encoder_sessions", profile="sample")
        assert "website" in path and "data" in path and "sample" in path
        assert "adr" in path
        assert "encoder_sessions" in path

    def test_get_export_path_raises_on_invalid_profile(self):
        """get_export_path should raise ValueError on invalid profile."""
        with pytest.raises(ValueError, match="Export profile 'invalid' not found"):
            config.get_export_path("sprint_trials", profile="invalid")

    def test_get_export_path_returns_posix_path(self):
        """get_export_path should return a string path (POSIX style on Windows)."""
        path = config.get_export_path("sprint_trials", profile="sample")
        assert isinstance(path, str)
        # Should use forward slashes (POSIX) or backslashes (Windows native)
        assert "/" in path or "\\" in path

"""Tests for src/utils/text.py."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

from src.utils.text import normalize_name


def test_normalize_name_lowercases():
    assert normalize_name("Alex") == "alex"


def test_normalize_name_strips_accents():
    assert normalize_name("García") == "garcia"
    assert normalize_name("López") == "lopez"
    assert normalize_name("Ñoño") == "nono"


def test_normalize_name_collapses_whitespace():
    assert normalize_name("Alex  Smith") == "alex smith"
    assert normalize_name("\tAlex\nSmith") == "alex smith"


def test_normalize_name_trims():
    assert normalize_name("  Alex Smith  ") == "alex smith"


def test_normalize_name_handles_empty_and_none():
    assert normalize_name("") == ""
    assert normalize_name(None) == ""


def test_normalize_name_full_pipeline():
    assert normalize_name("  María-José  García ") == "maria-jose garcia"

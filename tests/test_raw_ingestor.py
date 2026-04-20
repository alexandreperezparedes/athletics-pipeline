"""Tests for src/etl/raw_ingestor.py"""
import hashlib
import sys
import shutil
import uuid
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))

from src.etl.raw_ingestor import RawFileIngestor


@pytest.fixture(scope="module")
def sample_csv_content() -> bytes:
    return b"Date, Split, Finish, Comment\n2025/11/17 20:40:06, 0.12, 9.43, Martin 70-71-150\n"


class TestHashFile:
    def test_returns_sha256_hex_digest(self, tmp_path, sample_csv_content):
        csv = tmp_path / "test.csv"
        csv.write_bytes(sample_csv_content)
        ingestor = RawFileIngestor.__new__(RawFileIngestor)
        result = ingestor._hash_file(csv)
        expected = hashlib.sha256(sample_csv_content).hexdigest()
        assert result == expected

    def test_different_content_different_hash(self, tmp_path):
        file_a = tmp_path / "a.csv"
        file_b = tmp_path / "b.csv"
        file_a.write_bytes(b"content_a")
        file_b.write_bytes(b"content_b")
        ingestor = RawFileIngestor.__new__(RawFileIngestor)
        assert ingestor._hash_file(file_a) != ingestor._hash_file(file_b)

    def test_same_content_same_hash(self, tmp_path, sample_csv_content):
        file_a = tmp_path / "a.csv"
        file_b = tmp_path / "different_name.csv"
        file_a.write_bytes(sample_csv_content)
        file_b.write_bytes(sample_csv_content)
        ingestor = RawFileIngestor.__new__(RawFileIngestor)
        assert ingestor._hash_file(file_a) == ingestor._hash_file(file_b)


@pytest.fixture
def log_table() -> str:
    return f"bronze.test_log_{uuid.uuid4().hex[:8]}"


class TestRawFileIngestorRun:
    def test_first_run_copies_file_to_bronze(self, tmp_path, sample_csv_content, log_table):
        raw_dir = tmp_path / "raw" / "test_source_first"
        raw_dir.mkdir(parents=True)
        bronze_dir = tmp_path / "bronze"
        (raw_dir / "trial_01.csv").write_bytes(sample_csv_content)

        ingestor = RawFileIngestor("test_source_first", raw_base=str(tmp_path / "raw"), bronze_base=str(bronze_dir), log_table=log_table)
        ingested = ingestor.run()

        assert len(ingested) == 1
        dest = Path(ingested[0])
        assert dest.exists()
        assert dest.name == "trial_01.csv"
        assert "partition=" in str(dest)

    def test_second_run_skips_already_ingested(self, tmp_path, sample_csv_content, log_table):
        raw_dir = tmp_path / "raw" / "test_source_idempotent"
        raw_dir.mkdir(parents=True)
        bronze_dir = tmp_path / "bronze"
        (raw_dir / "trial_01.csv").write_bytes(sample_csv_content)

        ingestor = RawFileIngestor("test_source_idempotent", raw_base=str(tmp_path / "raw"), bronze_base=str(bronze_dir), log_table=log_table)
        first_run = ingestor.run()
        second_run = ingestor.run()

        assert len(first_run) == 1
        assert len(second_run) == 0

    def test_new_file_added_between_runs(self, tmp_path, sample_csv_content, log_table):
        raw_dir = tmp_path / "raw" / "test_source_newfile"
        raw_dir.mkdir(parents=True)
        bronze_dir = tmp_path / "bronze"
        (raw_dir / "trial_01.csv").write_bytes(sample_csv_content)

        ingestor = RawFileIngestor("test_source_newfile", raw_base=str(tmp_path / "raw"), bronze_base=str(bronze_dir), log_table=log_table)
        ingestor.run()

        (raw_dir / "trial_02.csv").write_bytes(b"Date, Split, Finish, Comment\n2025/11/18, 0.15, 9.10, Pedro 0-30-60\n")
        second_run = ingestor.run()

        assert len(second_run) == 1
        assert Path(second_run[0]).name == "trial_02.csv"

    def test_empty_raw_folder_returns_empty_list(self, tmp_path):
        raw_dir = tmp_path / "raw" / "test_source_empty"
        raw_dir.mkdir(parents=True)
        bronze_dir = tmp_path / "bronze"

        ingestor = RawFileIngestor("test_source_empty", raw_base=str(tmp_path / "raw"), bronze_base=str(bronze_dir))
        result = ingestor.run()

        assert result == []

    def test_hidden_files_are_skipped(self, tmp_path):
        import uuid
        raw_dir = tmp_path / "raw" / "test_source_hidden"
        raw_dir.mkdir(parents=True)
        bronze_dir = tmp_path / "bronze"
        (raw_dir / ".gitkeep").write_bytes(b"")
        (raw_dir / "trial.csv").write_bytes(b"Date,Split\n2025-01-01,0.12\n")
        log_table = f"bronze.test_log_{uuid.uuid4().hex[:8]}"

        ingestor = RawFileIngestor("test_source_hidden", raw_base=str(tmp_path / "raw"), bronze_base=str(bronze_dir), log_table=log_table)
        result = ingestor.run()

        assert len(result) == 1
        assert Path(result[0]).name == "trial.csv"

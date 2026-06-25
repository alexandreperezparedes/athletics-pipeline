"""Unit tests for connectors.

Tests the `CSVConnector`, `ExcelConnector`, and
`SinkConnector._resolve_path` partitioning logic.

"""
from pathlib import Path

import pytest

from src.connectors.sources import CSVConnector, ExcelConnector
from src.connectors.sinks.base import SinkConnector, _DEFAULT_PARTITIONS


# Minimal concrete subclass for testing the base helper
class _StubSink(SinkConnector):
    def run(self, data, destination, partitions=_DEFAULT_PARTITIONS, **kwargs):
        return self._resolve_path(destination, partitions)


_stub_sink = _StubSink()


def test_csv_connector_reads_sample(tmp_path):
    sample = tmp_path / "athletes_sample.csv"
    sample.write_text(
        "id,name,lastname\n101,Sample,Athlete\n102,Test,Runner\n",
        encoding="utf-8",
    )
    connector = CSVConnector()
    df = connector.run(str(sample))

    assert df.count() > 0
    assert '_source_file' in df.columns
    assert '_ingest_timestamp' in df.columns
    # basic expected column
    assert 'id' in df.columns


def test_csv_connector_empty_partition_raises(tmp_path):
    from src.connectors.sources.csv import CSVConnector
    partition = tmp_path / "partition=20260101"
    partition.mkdir(parents=True)
    with pytest.raises(FileNotFoundError, match="No CSV files"):
        CSVConnector().run(str(tmp_path), mode="latest")


def test_csv_connector_directory_attaches_source_file(tmp_path):
    from src.connectors.sources.csv import CSVConnector
    partition = tmp_path / "partition=20260101"
    partition.mkdir(parents=True)
    (partition / "a.csv").write_text("col1,col2\n1,2\n", encoding="utf-8")
    (partition / "b.csv").write_text("col1,col2\n3,4\n", encoding="utf-8")
    df = CSVConnector().run(str(tmp_path), mode="latest")
    assert "_source_file" in df.columns
    files_in_df = {row["_source_file"] for row in df.collect()}
    assert files_in_df == {"a.csv", "b.csv"}


def test_csv_connector_directory_attaches_partition(tmp_path):
    from src.connectors.sources.csv import CSVConnector
    partition = tmp_path / "partition=20260101"
    partition.mkdir(parents=True)
    (partition / "a.csv").write_text("col1,col2\n1,2\n", encoding="utf-8")

    row = CSVConnector().run(str(tmp_path), mode="latest").first()

    assert row["partition"] == "20260101"


def test_excel_connector_reads_tmp_excel(tmp_path):
    # Create a small Excel file using openpyxl.
    from openpyxl import Workbook
    
    xlsx_path = tmp_path / "test_sheet.xlsx"
    wb = Workbook()
    ws = wb.active
    ws.append(['a', 'b'])  # header
    ws.append([1, 'x'])
    ws.append([2, 'y'])
    wb.save(xlsx_path)

    connector = ExcelConnector()
    df = connector.run(str(xlsx_path), sheet_name=0)

    assert df.count() > 0
    assert '_source_file' in df.columns
    assert '_sheet_name' in df.columns
    assert '_ingest_timestamp' in df.columns
    # original data present
    assert 'a' in df.columns and 'b' in df.columns


def test_resolve_path_no_partitions():
    assert _stub_sink._resolve_path("data/out.jsonl", None) == "data/out.jsonl"


def test_resolve_path_empty_partitions():
    assert _stub_sink._resolve_path("data/out.jsonl", {}) == "data/out.jsonl"


def test_resolve_path_single_partition():
    result = _stub_sink._resolve_path("data/out.jsonl", {"date": "20260409"})
    # Normalize path separators for cross-platform compatibility
    assert result.replace("\\", "/") == "data/date=20260409/out.jsonl"


def test_resolve_path_multiple_partitions():
    result = _stub_sink._resolve_path(
        "data/out.jsonl", {"entity": "athletes", "date": "20260409"}
    )
    # Normalize path separators for cross-platform compatibility
    assert result.replace("\\", "/") == "data/entity=athletes/date=20260409/out.jsonl"


def test_resolve_path_no_directory():
    result = _stub_sink._resolve_path("out.jsonl", {"date": "20260409"})
    # Normalize path separators for cross-platform compatibility
    assert result.replace("\\", "/") == "date=20260409/out.jsonl"


# JSONSink tests
import json
import os
from datetime import datetime
from src.connectors.sinks import JSONSink
from src.utils.config import config


def test_json_sink_list_of_dicts_no_partition(tmp_path):
    records = [{"id": 1, "name": "Alice"}, {"id": 2, "name": "Bob"}]
    dest = str(tmp_path / "out.jsonl")
    path = JSONSink().run(records, dest, partitions=None)
    assert os.path.exists(path)
    lines = Path(path).read_text(encoding="utf-8").splitlines()
    assert [json.loads(line) for line in lines] == [
        {"id": 1, "name": "Alice"},
        {"id": 2, "name": "Bob"},
    ]


def test_json_sink_list_of_dicts_with_partition(tmp_path):
    records = [{"id": 1}]
    dest = str(tmp_path / "out.jsonl")
    path = JSONSink().run(records, dest, partitions={"partition": "20260409"})
    assert "partition=20260409" in path.replace("\\", "/")
    assert os.path.exists(path)
    lines = Path(path).read_text(encoding="utf-8").splitlines()
    assert [json.loads(line) for line in lines] == [{"id": 1}]


def test_json_sink_list_of_dicts_json_format_writes_array(tmp_path):
    records = [{"id": 1}, {"id": 2}]
    dest = str(tmp_path / "out.json")
    path = JSONSink().run(records, dest, partitions=None, format="json")
    assert os.path.exists(path)
    assert json.loads(Path(path).read_text(encoding="utf-8")) == [{"id": 1}, {"id": 2}]


def test_json_sink_default_partition_is_today(tmp_path):
    records = [{"id": 1}]
    dest = str(tmp_path / "out.jsonl")
    path = JSONSink().run(records, dest)
    today = datetime.now().strftime("%Y%m%d")
    assert f"date={today}" in path.replace("\\", "/")


def test_json_sink_creates_directory(tmp_path):
    records = [{"x": 1}]
    dest = str(tmp_path / "deep" / "nested" / "out.jsonl")
    path = JSONSink().run(records, dest, partitions=None)
    assert os.path.exists(path)


def test_json_sink_dataframe_default_is_jsonl(tmp_path):
    spark = config.get_spark()
    df = spark.createDataFrame([{"id": 1}, {"id": 2}])
    dest = str(tmp_path / "df_out.jsonl")
    path = JSONSink().run(df, dest, partitions=None)
    lines = Path(path).read_text(encoding="utf-8").splitlines()
    assert [json.loads(line) for line in lines] == [{"id": 1}, {"id": 2}]


def test_json_sink_dataframe_json_format_writes_array(tmp_path):
    spark = config.get_spark()
    df = spark.createDataFrame([{"id": 1}, {"id": 2}])
    dest = str(tmp_path / "df_out.json")
    path = JSONSink().run(df, dest, partitions=None, format="json")
    assert json.loads(Path(path).read_text(encoding="utf-8")) == [{"id": 1}, {"id": 2}]


def test_json_sink_rejects_unknown_format(tmp_path):
    with pytest.raises(ValueError, match="Unsupported JSONSink format"):
        JSONSink().run([{"id": 1}], str(tmp_path / "out.json"), partitions=None, format="yaml")


# RestApiConnector tests
from src.connectors.sources.rest_api import RestApiConnector


class _StubRestApi(RestApiConnector):
    """Minimal concrete subclass for testing."""

    def authenticate(self) -> None:
        pass

    def fetch_records(self, source: str, **kwargs):
        return [{"id": 1, "value": "alpha"}, {"id": 2, "value": "beta"}]


def test_rest_api_run_returns_list_of_dicts():
    connector = _StubRestApi()
    result = connector.run("any_source")
    assert isinstance(result, list)
    assert len(result) == 2
    assert result[0] == {"id": 1, "value": "alpha"}


def test_rest_api_run_empty_source_returns_empty_list():
    class _EmptyApi(RestApiConnector):
        def authenticate(self): pass
        def fetch_records(self, source, **kwargs): return []

    result = _EmptyApi().run("empty")
    assert result == []


def test_rfea_ranking_connector_is_exported():
    from src.connectors.sources import RfeaRankingConnector

    assert RfeaRankingConnector is not None

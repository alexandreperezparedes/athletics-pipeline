"""Unit tests for connectors and ingestion helpers.

Tests the `CSVConnector`, `ExcelConnector`, `ingest_via_connector` helper,
and `SinkConnector._resolve_path` partitioning logic.

"""
from pathlib import Path
from src.connectors import get_connector
from src.connectors.sources import CSVConnector, DeltaConnector, ExcelConnector
from src.connectors.sinks.base import SinkConnector, _DEFAULT_PARTITIONS
from src.etl.ingest import ingest_via_connector


# Minimal concrete subclass for testing the base helper
class _StubSink(SinkConnector):
    def run(self, data, destination, partitions=_DEFAULT_PARTITIONS, **kwargs):
        return self._resolve_path(destination, partitions)


_stub_sink = _StubSink()


def test_csv_connector_reads_sample():
    sample = Path(__file__).parent.parent / "data" / "sample" / "athletes_sample.csv"
    connector = CSVConnector()
    df = connector.run(str(sample))

    assert df.count() > 0
    assert '_source_file' in df.columns
    assert '_ingest_timestamp' in df.columns
    # basic expected column
    assert 'id' in df.columns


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


def test_get_connector_factory():
    c1 = get_connector('csv')
    assert isinstance(c1, CSVConnector)

    c2 = get_connector('excel')
    assert isinstance(c2, ExcelConnector)

    c3 = get_connector('delta')
    assert isinstance(c3, DeltaConnector)


def test_ingest_via_connector_no_write():
    # Use sample CSV and don't write to bronze to avoid side-effects
    sample = Path(__file__).parent.parent / "data" / "sample" / "athletes_sample.csv"
    df = ingest_via_connector(str(sample), 'athletes', connector='csv', write=False)

    assert df.count() > 0
    assert '_layer' in df.columns
    # Check first row has bronze layer
    first_row = df.select('_layer').first()
    assert first_row['_layer'] == 'bronze'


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


def test_json_sink_list_of_dicts_no_partition(tmp_path):
    records = [{"id": 1, "name": "Alice"}, {"id": 2, "name": "Bob"}]
    dest = str(tmp_path / "out.jsonl")
    path = JSONSink().run(records, dest, partitions=None)
    assert os.path.exists(path)
    lines = Path(path).read_text(encoding="utf-8").strip().splitlines()
    assert len(lines) == 2
    assert json.loads(lines[0]) == {"id": 1, "name": "Alice"}
    assert json.loads(lines[1]) == {"id": 2, "name": "Bob"}


def test_json_sink_list_of_dicts_with_partition(tmp_path):
    records = [{"id": 1}]
    dest = str(tmp_path / "out.jsonl")
    path = JSONSink().run(records, dest, partitions={"partition": "20260409"})
    assert "partition=20260409" in path.replace("\\", "/")
    assert os.path.exists(path)
    lines = Path(path).read_text(encoding="utf-8").strip().splitlines()
    assert json.loads(lines[0]) == {"id": 1}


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

import argparse
import json
import sqlite3
from datetime import datetime

import pytest
import pyspark.sql.functions as sf
from pyspark.errors import AnalysisException
from pyspark.sql.types import (
    DoubleType,
    DateType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from src.orchestration.flows.chronojump import etl as chronojump_etl
from src.orchestration.flows.chronojump.etl import ChronojumpFlow
from src.utils.config import config


def _build_source(path):
    with sqlite3.connect(path) as con:
        con.execute("CREATE TABLE preferences (name TEXT, value TEXT)")
        con.execute("INSERT INTO preferences VALUES ('databaseVersion', '2.46')")
        con.execute(
            "CREATE TABLE jump (uniqueID INTEGER, personID INTEGER, "
            "sessionID INTEGER, type TEXT, tv REAL, tc REAL, fall REAL, "
            "weight REAL, description TEXT, angle REAL, simulated INTEGER, datetime TEXT)"
        )
        con.execute(
            "INSERT INTO jump VALUES "
            "(1, 7, 3, 'CMJ', 0.5, 0.2, 0, 0, 'private comment', 90, 0, "
            "'2026-01-01_12-00-00')"
        )
        con.execute(
            "CREATE TABLE forceRFD (code TEXT, active INTEGER, function TEXT, "
            "type TEXT, num1 REAL, num2 REAL)"
        )
        con.execute("INSERT INTO forceRFD VALUES ('RFD', 1, 'raw', 'instant', 1.0, 2.0)")
        con.execute("CREATE TABLE privateExtension (uniqueID INTEGER)")
        con.commit()


class _FakeSpark:
    def createDataFrame(self, records):
        return list(records)


class _FakeSink:
    writes = []

    def run(self, df, table=None, mode="overwrite", **kwargs):
        self.writes.append((table, mode, list(df)))
        return table


class _FakeSparkCatalog:
    def __init__(self, tables):
        self.tables = tables

    def table(self, name):
        return self.tables[name]


class _FakeLookupStep:
    should_raise = False

    def __init__(self, **kwargs):
        self.kwargs = kwargs

    def run(self, df, entity):
        if self.should_raise:
            raise AnalysisException("[TABLE_OR_VIEW_NOT_FOUND] missing silver.athletes")
        return df.withColumn("athlete_id", sf.lit(10))


def _configure_ingest(monkeypatch, tmp_path):
    _FakeSink.writes = []
    monkeypatch.setattr(chronojump_etl.config, "get_spark", lambda: _FakeSpark())
    monkeypatch.setattr(chronojump_etl, "DeltaSink", _FakeSink)
    monkeypatch.setattr(chronojump_etl, "_state_path", lambda: tmp_path / "state.json")


def test_full_load_appends_source_rows_with_minimal_provenance(monkeypatch, tmp_path):
    source = tmp_path / "chronojump.db"
    _build_source(source)
    _configure_ingest(monkeypatch, tmp_path)

    result = ChronojumpFlow()._ingest(str(source), "snapshot_file", "full")

    jump_write = next(write for write in _FakeSink.writes if write[0] == "bronze.chronojump_jump")
    row = jump_write[2][0]
    assert jump_write[1] == "append"
    assert row["uniqueID"] == 1
    assert set(row) >= {
        "_ingest_batch_id",
        "_ingest_mode",
        "_ingested_at",
        "_database_version",
        "_source_strategy",
    }
    assert row["_ingest_mode"] == "full"
    state = json.loads((tmp_path / "state.json").read_text(encoding="utf-8"))
    assert state["last_full_batch_id"] == result["batch_id"]
    assert state["watermarks"]["jump"] == 1
    assert "forceRFD" not in state["watermarks"]


def test_full_load_writes_tables_without_declared_key_column(monkeypatch, tmp_path):
    source = tmp_path / "chronojump.db"
    _build_source(source)
    _configure_ingest(monkeypatch, tmp_path)

    result = ChronojumpFlow()._ingest(str(source), "snapshot_file", "full")

    force_rfd_write = next(
        write for write in _FakeSink.writes if write[0] == "bronze.chronojump_force_r_f_d"
    )
    assert result["tables"]["forceRFD"] == 1
    assert force_rfd_write[2][0]["code"] == "RFD"
    state = json.loads((tmp_path / "state.json").read_text(encoding="utf-8"))
    assert "forceRFD" not in state["watermarks"]


def test_incremental_load_uses_saved_watermark(monkeypatch, tmp_path):
    source = tmp_path / "chronojump.db"
    _build_source(source)
    _configure_ingest(monkeypatch, tmp_path)
    flow = ChronojumpFlow()
    flow._ingest(str(source), "snapshot_file", "full")
    _FakeSink.writes = []

    with sqlite3.connect(source) as con:
        con.execute(
            "INSERT INTO jump VALUES "
            "(2, 7, 3, 'SJ', 0.4, 0.1, 0, 0, 'private comment', 90, 0, "
            "'2026-01-02_12-00-00')"
        )
        con.commit()

    flow._ingest(str(source), "snapshot_file", "incremental")

    jump_write = next(write for write in _FakeSink.writes if write[0] == "bronze.chronojump_jump")
    assert [row["uniqueID"] for row in jump_write[2]] == [2]
    force_rfd_write = next(
        write for write in _FakeSink.writes if write[0] == "bronze.chronojump_force_r_f_d"
    )
    assert [row["code"] for row in force_rfd_write[2]] == ["RFD"]
    state = json.loads((tmp_path / "state.json").read_text(encoding="utf-8"))
    assert state["watermarks"]["jump"] == 2
    assert "forceRFD" not in state["watermarks"]


def test_incremental_load_requires_prior_full_baseline(monkeypatch, tmp_path):
    source = tmp_path / "chronojump.db"
    _build_source(source)
    _configure_ingest(monkeypatch, tmp_path)

    with pytest.raises(ValueError, match="full"):
        ChronojumpFlow()._ingest(str(source), "snapshot_file", "incremental")


def test_cli_exposes_source_and_load_options(monkeypatch):
    flow = ChronojumpFlow()
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="flow")
    flow.add_subparser(sub)
    args = parser.parse_args(
        [
            "chronojump",
            "--mode",
            "incremental",
            "--source-path",
            "source.db",
            "--source-strategy",
            "live_snapshot",
        ]
    )
    captured = {}
    monkeypatch.setattr(flow, "run", lambda **kwargs: captured.update(kwargs) or {})

    assert flow._run_from_args(args) == 0
    assert captured["mode"] == "incremental"
    assert captured["source_path"] == "source.db"
    assert captured["source_strategy"] == "live_snapshot"


def test_metadata_inspection_uses_config_and_never_exposes_source_values(monkeypatch, tmp_path):
    source = tmp_path / "chronojump.db"
    _build_source(source)
    monkeypatch.setattr(
        chronojump_etl.config,
        "_pipeline_config",
        {
            "chronojump": {
                "source_path": str(source),
                "source_strategy": "snapshot_file",
            }
        },
    )

    result = ChronojumpFlow().inspect_metadata()

    assert result["database_version"] == "2.46"
    assert result["supported_tables_present"] == ["forceRFD", "jump", "preferences"]
    assert result["unknown_persisted_tables"] == ["privateExtension"]
    assert result["tables"]["jump"]["row_count"] == 1
    assert result["tables"]["jump"]["max_unique_id"] == 1
    assert result["force_sensor_summary"] is None
    serialized = json.dumps(result)
    assert "private comment" not in serialized
    assert "2026-01-01" not in serialized


def test_metadata_inspection_reports_missing_configured_source(monkeypatch):
    monkeypatch.setattr(
        chronojump_etl.config,
        "_pipeline_config",
        {
            "chronojump": {
                "source_path": "data/chronojump/chronojump.db",
                "source_strategy": "snapshot_file",
            }
        },
    )

    with pytest.raises(FileNotFoundError, match="chronojump.source_path"):
        ChronojumpFlow().inspect_metadata()


def test_cli_metadata_inspection_prints_report_without_running_flow(monkeypatch, capsys):
    flow = ChronojumpFlow()
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="flow")
    flow.add_subparser(sub)
    args = parser.parse_args(["chronojump", "--inspect-metadata"])
    report = {"database_version": "2.46", "tables": {}}
    monkeypatch.setattr(flow, "inspect_metadata", lambda **kwargs: report)
    monkeypatch.setattr(
        flow,
        "run",
        lambda **kwargs: pytest.fail("metadata inspection must not execute the ETL flow"),
    )

    assert flow._run_from_args(args) == 0
    assert json.loads(capsys.readouterr().out) == report


def test_silver_persons_nulls_ancient_birth_dates(monkeypatch):
    try:
        spark = config.get_spark()
    except Exception as exc:
        pytest.skip(f"Spark is unavailable in this environment: {exc}")

    source = spark.createDataFrame(
        [
            {
                "uniqueID": 1,
                "name": "Alex Athlete",
                "sex": "M",
                "dateborn": "0001-01-01",
                "description": "placeholder date",
            }
        ]
    )
    monkeypatch.setattr(ChronojumpFlow, "_current_rows", lambda self, table: source)

    row = ChronojumpFlow()._silver_persons("2026-05-28T00:00:00").collect()[0]

    assert row["birth_date"] is None


def test_silver_jumps_parses_chronojump_datetime(monkeypatch):
    try:
        spark = config.get_spark()
    except Exception as exc:
        pytest.skip(f"Spark is unavailable in this environment: {exc}")

    source = spark.createDataFrame(
        [
            {
                "uniqueID": 1,
                "personID": 7,
                "sessionID": 3,
                "type": "CMJ",
                "tv": 0.5,
                "tc": 0.2,
                "fall": 0.0,
                "weight": 0.0,
                "description": "jump",
                "angle": 90.0,
                "simulated": 0,
                "datetime": "2023-11-19_13-02-13",
            }
        ]
    )
    monkeypatch.setattr(ChronojumpFlow, "_current_rows", lambda self, table: source)

    row = ChronojumpFlow()._silver_jumps("2026-05-28T00:00:00").collect()[0]

    assert str(row["test_datetime"]) == "2023-11-19 13:02:13"


def test_gold_builds_jump_results_from_existing_silver_tables(monkeypatch):
    try:
        spark = config.get_spark()
    except Exception as exc:
        pytest.skip(f"Spark is unavailable in this environment: {exc}")
    tables = {
        "silver.chronojump_jumps": spark.createDataFrame(
            [
                {
                    "source_jump_id": 1,
                    "source_person_id": 7,
                    "source_session_id": 3,
                    "jump_type": "CMJ",
                    "flight_time": 0.5,
                    "contact_time": 0.2,
                    "fall": 0.0,
                    "weight": 0.0,
                    "description": "simple note",
                    "angle": 90.0,
                    "simulated": 0,
                    "test_datetime": datetime(2024, 9, 1, 10, 0, 0),
                },
                {
                    "source_jump_id": 3,
                    "source_person_id": 7,
                    "source_session_id": 3,
                    "jump_type": "CMJ",
                    "flight_time": 0.6,
                    "contact_time": 0.2,
                    "fall": 0.0,
                    "weight": 0.0,
                    "description": "simple note",
                    "angle": 90.0,
                    "simulated": 0,
                    "test_datetime": datetime(2024, 9, 1, 10, 5, 0),
                },
                {
                    "source_jump_id": 4,
                    "source_person_id": 7,
                    "source_session_id": 3,
                    "jump_type": "CMJ",
                    "flight_time": 0.4,
                    "contact_time": 0.2,
                    "fall": 0.0,
                    "weight": 0.0,
                    "description": "simple note",
                    "angle": 90.0,
                    "simulated": 0,
                    "test_datetime": datetime(2024, 10, 1, 10, 0, 0),
                }
            ],
            StructType(
                [
                    StructField("source_jump_id", IntegerType(), True),
                    StructField("source_person_id", IntegerType(), True),
                    StructField("source_session_id", IntegerType(), True),
                    StructField("jump_type", StringType(), True),
                    StructField("flight_time", DoubleType(), True),
                    StructField("contact_time", DoubleType(), True),
                    StructField("fall", DoubleType(), True),
                    StructField("weight", DoubleType(), True),
                    StructField("description", StringType(), True),
                    StructField("angle", DoubleType(), True),
                    StructField("simulated", IntegerType(), True),
                    StructField("test_datetime", TimestampType(), True),
                ]
            ),
        ),
        "silver.chronojump_reactive_jumps": spark.createDataFrame(
            [
                {
                    "source_jump_id": 2,
                    "source_person_id": 7,
                    "source_session_id": 3,
                    "jump_type": "RJ",
                    "max_flight_time": 0.6,
                    "max_contact_time": 0.3,
                    "fall": 0.0,
                    "weight": 0.0,
                    "description": "reactive note",
                    "avg_flight_time": 0.55,
                    "avg_contact_time": 0.25,
                    "flight_times": "0.50=0.60",
                    "contact_times": "0.20=0.30",
                    "jumps": 5,
                    "total_time": 12.0,
                    "angle_string": "90",
                    "simulated": 0,
                    "test_datetime": datetime(2024, 9, 2, 10, 0, 0),
                }
            ],
            StructType(
                [
                    StructField("source_jump_id", IntegerType(), True),
                    StructField("source_person_id", IntegerType(), True),
                    StructField("source_session_id", IntegerType(), True),
                    StructField("jump_type", StringType(), True),
                    StructField("max_flight_time", DoubleType(), True),
                    StructField("max_contact_time", DoubleType(), True),
                    StructField("fall", DoubleType(), True),
                    StructField("weight", DoubleType(), True),
                    StructField("description", StringType(), True),
                    StructField("avg_flight_time", DoubleType(), True),
                    StructField("avg_contact_time", DoubleType(), True),
                    StructField("flight_times", StringType(), True),
                    StructField("contact_times", StringType(), True),
                    StructField("jumps", IntegerType(), True),
                    StructField("total_time", DoubleType(), True),
                    StructField("angle_string", StringType(), True),
                    StructField("simulated", IntegerType(), True),
                    StructField("test_datetime", TimestampType(), True),
                ]
            ),
        ),
        "silver.chronojump_persons": spark.createDataFrame(
            [{"source_person_id": 7, "_athlete_name": "Alex Athlete"}]
        ),
        "silver.chronojump_person_sessions": spark.createDataFrame(
            [{"source_person_id": 7, "source_session_id": 3, "weight_kg": 70.0}]
        ),
        "silver.chronojump_sessions": spark.createDataFrame(
            [{"source_session_id": 3, "session_name": "Session A", "session_date": None}],
            StructType(
                [
                    StructField("source_session_id", IntegerType(), True),
                    StructField("session_name", StringType(), True),
                    StructField("session_date", DateType(), True),
                ]
            ),
        ),
        "silver.chronojump_jump_types": spark.createDataFrame(
            [{"jump_type": "CMJ", "description": "Countermovement jump"}]
        ),
        "silver.chronojump_reactive_jump_types": spark.createDataFrame(
            [{"jump_type": "RJ", "description": "Reactive jump"}]
        ),
    }
    _FakeSink.writes = []
    _FakeLookupStep.should_raise = False
    monkeypatch.setattr(chronojump_etl.config, "get_spark", lambda: _FakeSparkCatalog(tables))
    monkeypatch.setattr(chronojump_etl, "DeltaSink", _FakeSink)
    monkeypatch.setattr(chronojump_etl, "LookupStep", _FakeLookupStep)

    result = ChronojumpFlow()._gold()

    rows = {
        (row["event_kind"], row["source_event_id"]): row.asDict()
        for row in result.collect()
    }
    assert set(rows) == {("jump", 1), ("reactive_jump", 2), ("jump", 3), ("jump", 4)}
    assert rows[("jump", 1)]["type_description"] == "Countermovement jump"
    assert rows[("reactive_jump", 2)]["type_description"] == "Reactive jump"
    assert rows[("jump", 1)]["athlete_id"] == 10
    assert rows[("reactive_jump", 2)]["athlete_id"] == 10
    assert rows[("jump", 1)]["body_weight_kg"] == 70.0
    assert rows[("jump", 1)]["extra_weight_kg"] == 0.0
    assert str(rows[("jump", 1)]["test_date"]) == "2024-09-01"
    assert rows[("jump", 1)]["test_year"] == 2024
    assert rows[("jump", 1)]["season"] == "2024-2025"
    assert rows[("jump", 1)]["session_attempt_number"] == 1
    assert rows[("jump", 1)]["session_attempt_count"] == 2
    assert rows[("jump", 1)]["jump_height_m"] == pytest.approx(0.3065625)
    assert rows[("jump", 1)]["jump_height_cm"] == pytest.approx(30.65625)
    assert rows[("jump", 1)]["initial_speed_ms"] == pytest.approx(2.4525, rel=1e-4)
    assert rows[("jump", 1)]["q_index"] == pytest.approx(2.5)
    assert rows[("jump", 1)]["dj_index"] == pytest.approx(150.0)
    assert rows[("jump", 1)]["reactive_strength_index"] == pytest.approx(1.5328125)
    assert rows[("jump", 1)]["dynamic_rebound_index"] == pytest.approx(0.78125)
    assert rows[("jump", 1)]["jump_power_formula"] == "Chronojump DJ"
    assert rows[("jump", 1)]["jump_power_w"] == pytest.approx(
        70.0 * 9.81 * (1.22625 * 0.5**2) / 0.2
    )
    assert rows[("jump", 1)]["normalized_power_w_kg"] == pytest.approx(
        rows[("jump", 1)]["jump_power_w"] / 70.0
    )
    assert rows[("jump", 1)]["stiffness"] == pytest.approx(
        70.0
        * 3.141592653589793
        * (0.5 + 0.2)
        / (0.2**2 * (((0.5 + 0.2) / 3.141592653589793) - 0.2 / 4.0))
    )
    assert rows[("jump", 1)]["session_max_jump_height_cm"] == pytest.approx(
        rows[("jump", 3)]["jump_height_cm"]
    )
    assert rows[("jump", 1)]["session_min_jump_height_cm"] == pytest.approx(
        rows[("jump", 1)]["jump_height_cm"]
    )
    assert rows[("jump", 1)]["session_avg_jump_height_cm"] == pytest.approx(
        (rows[("jump", 1)]["jump_height_cm"] + rows[("jump", 3)]["jump_height_cm"]) / 2.0
    )
    assert rows[("jump", 3)]["session_attempt_number"] == 2
    assert rows[("jump", 4)]["session_attempt_number"] == 1
    assert rows[("jump", 4)]["season_to_date_max_jump_height_cm"] == pytest.approx(
        rows[("jump", 3)]["jump_height_cm"]
    )
    assert rows[("jump", 4)]["season_to_date_min_jump_height_cm"] == pytest.approx(
        rows[("jump", 4)]["jump_height_cm"]
    )
    assert rows[("reactive_jump", 2)]["jump_height_m"] == pytest.approx(
        4.905 * (0.55 / 2.0) ** 2
    )
    assert rows[("reactive_jump", 2)]["normalized_reactive_bosco_power_w_kg"] == pytest.approx(
        rows[("reactive_jump", 2)]["reactive_bosco_power_w"] / 70.0
    )
    assert rows[("reactive_jump", 2)]["session_attempt_number"] == 1
    assert rows[("reactive_jump", 2)]["session_attempt_count"] == 1
    assert rows[("reactive_jump", 2)]["q_index"] == pytest.approx(2.2)
    assert rows[("reactive_jump", 2)]["reactive_bosco_power_w"] == pytest.approx(
        9.81 * 9.81 * 0.55 * 5 * 12.0 / (4.0 * 5 * (12.0 - 0.55 * 5))
    )
    assert _FakeSink.writes[0][0] == "gold.chronojump_jump_results"
    assert _FakeSink.writes[0][1] == "overwrite"


def test_attach_athletes_preserves_rows_when_silver_athletes_is_missing(monkeypatch):
    try:
        spark = config.get_spark()
    except Exception as exc:
        pytest.skip(f"Spark is unavailable in this environment: {exc}")
    source = spark.createDataFrame([{"_athlete_name": "Alex Athlete", "source_event_id": 1}])
    _FakeLookupStep.should_raise = True
    monkeypatch.setattr(chronojump_etl, "LookupStep", _FakeLookupStep)

    result = ChronojumpFlow()._attach_athletes(source)

    row = result.collect()[0]
    assert row["source_event_id"] == 1
    assert row["athlete_id"] is None
    _FakeLookupStep.should_raise = False

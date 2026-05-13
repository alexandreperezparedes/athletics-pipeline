import argparse
import json
from pathlib import Path

from pyspark.sql.types import DateType, IntegerType, StringType, StructField, StructType

from src.connectors.sinks.delta import DeltaSink
from src.etl.steps import LookupStep
from src.orchestration.flows.rfea_ranking import etl as rfea_etl
from src.orchestration.flows.rfea_ranking.etl import RfeaRankingFlow
from src.orchestration.flows.rfea_ranking.queries import RFEA_RANKING_STEPS
from src.utils.config import config


def _patch_athletes_lookup_target(
    monkeypatch, layer: str = "gold", target: str = "test_athletes_lookup"
) -> str:
    lookup_step = next(
        step for step in RFEA_RANKING_STEPS["rfea_ranking"][layer] if isinstance(step, LookupStep)
    )
    monkeypatch.setattr(lookup_step, "_target", target)
    return target


def test_rfea_flow_registered_in_cli_registry():
    from src.orchestration.flows import _REGISTRY

    names = [flow.name for flow in _REGISTRY]
    assert "rfea_ranking" in names


def test_rfea_flow_cli_parses_new_flags(monkeypatch):
    flow = RfeaRankingFlow()
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="flow")
    flow.add_subparser(sub)
    args = parser.parse_args(
        [
            "rfea-ranking",
            "--mode",
            "season",
            "--season",
            "2025,2024",
            "--discovery-mode",
            "ranking",
            "--page-size",
            "4000",
            "--max-pages-per-scope",
            "10",
            "--include-foreign",
            "--all-modes",
        ]
    )

    captured = {}

    def fake_run(self, **kwargs):
        captured.update(kwargs)
        return {"bronze": None, "silver": None, "gold": None}

    monkeypatch.setattr(type(flow), "__call__", fake_run)
    code = flow._run_from_args(args)
    assert code == 0
    assert captured["mode"] == "season"
    assert captured["seasons"] == ["2025", "2024"]
    assert captured["discovery_mode"] == "ranking"
    assert captured["page_size"] == 4000
    assert captured["max_pages_per_scope"] == 10
    assert captured["include_foreign"] is True
    assert captured["all_modes"] is True


def test_rfea_flow_cli_default_includes_foreign(monkeypatch):
    flow = RfeaRankingFlow()
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="flow")
    flow.add_subparser(sub)
    args = parser.parse_args(["rfea-ranking", "--mode", "season", "--season", "2025"])

    captured = {}

    def fake_run(self, **kwargs):
        captured.update(kwargs)
        return {"bronze": None, "silver": None, "gold": None}

    monkeypatch.setattr(type(flow), "__call__", fake_run)
    code = flow._run_from_args(args)
    assert code == 0
    assert captured["include_foreign"] is True


def test_rfea_flow_cli_parses_resume_flag(monkeypatch):
    flow = RfeaRankingFlow()
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="flow")
    flow.add_subparser(sub)
    args = parser.parse_args(["rfea-ranking", "--mode", "season", "--season", "2025", "--resume"])

    captured = {}

    def fake_run(self, **kwargs):
        captured.update(kwargs)
        return {"bronze": None, "silver": None, "gold": None}

    monkeypatch.setattr(type(flow), "__call__", fake_run)
    code = flow._run_from_args(args)
    assert code == 0
    assert captured["resume"] is True


def test_rfea_flow_cli_parses_reuse_filters_flag(monkeypatch):
    flow = RfeaRankingFlow()
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="flow")
    flow.add_subparser(sub)
    args = parser.parse_args(
        ["rfea-ranking", "--mode", "season", "--season", "2025", "--reuse-filters"]
    )

    captured = {}

    def fake_run(self, **kwargs):
        captured.update(kwargs)
        return {"bronze": None, "silver": None, "gold": None}

    monkeypatch.setattr(type(flow), "__call__", fake_run)
    code = flow._run_from_args(args)
    assert code == 0
    assert captured["reuse_filters"] is True


def test_rfea_flow_cli_parses_max_pages_flag(monkeypatch):
    flow = RfeaRankingFlow()
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="flow")
    flow.add_subparser(sub)
    args = parser.parse_args(
        ["rfea-ranking", "--mode", "season", "--season", "2025", "--max-pages", "1"]
    )

    captured = {}

    def fake_run(self, **kwargs):
        captured.update(kwargs)
        return {"bronze": None, "silver": None, "gold": None}

    monkeypatch.setattr(type(flow), "__call__", fake_run)
    code = flow._run_from_args(args)
    assert code == 0
    assert captured["max_pages"] == 1


def test_ingest_writes_failure_ledger_when_present(monkeypatch, tmp_path: Path):
    flow = RfeaRankingFlow()

    class FakeConnector:
        def run(self, *args, **kwargs):
            return [{"athlete_id": "A1", "MARCA": "6.60"}]

        def get_failures(self):
            return [{"stage": "fetch_page", "status_code": 403, "endpoint": "x"}]

        def get_run_status(self):
            return {
                "last_success_scope_key": "",
                "last_success_page": 0,
                "stopped_on_ban": False,
                "stop_reason": "",
            }

    writes = []

    class FakeSink:
        def run(self, records, dest, partitions=None):
            writes.append((records, dest, partitions))
            return str(dest)

    monkeypatch.setattr(
        "src.orchestration.flows.rfea_ranking.etl.RfeaRankingConnector", lambda: FakeConnector()
    )
    monkeypatch.setattr("src.orchestration.flows.rfea_ranking.etl.JSONSink", lambda: FakeSink())
    monkeypatch.setattr(
        "src.orchestration.flows.rfea_ranking.etl._bronze_entity_dir",
        lambda: str(tmp_path / "rfea_ranking"),
    )
    monkeypatch.setitem(rfea_etl.config.paths, "bronze", str(tmp_path))

    flow._ingest(mode="season", seasons=["2025"])

    assert len(writes) == 2
    assert "rfea_ranking" in writes[0][1]
    assert "rfea_ranking_failures" in writes[1][1]


def test_ingest_passes_resume_checkpoint_to_connector(monkeypatch, tmp_path: Path):
    flow = RfeaRankingFlow()
    captured = {}

    class FakeConnector:
        def run(self, *args, **kwargs):
            captured.update(kwargs)
            return []

        def get_failures(self):
            return []

        def get_run_status(self):
            return {"last_success_scope_key": "abc", "last_success_page": 7}

    class FakeSink:
        def run(self, records, dest, partitions=None):
            return str(dest)

    monkeypatch.setattr(
        "src.orchestration.flows.rfea_ranking.etl.RfeaRankingConnector", lambda: FakeConnector()
    )
    monkeypatch.setattr("src.orchestration.flows.rfea_ranking.etl.JSONSink", lambda: FakeSink())
    monkeypatch.setattr(
        "src.orchestration.flows.rfea_ranking.etl._bronze_entity_dir",
        lambda: str(tmp_path / "rfea_ranking"),
    )
    monkeypatch.setitem(rfea_etl.config.paths, "bronze", str(tmp_path))

    state_dir = tmp_path / "rfea_ranking_state"
    state_dir.mkdir(parents=True)
    (state_dir / "latest.json").write_text(
        '{"last_success_scope_key":"scope-1","last_success_page":4}', encoding="utf-8"
    )

    flow._ingest(mode="season", seasons=["2025"], resume=True)

    assert captured["resume_scope_key"] == "scope-1"
    assert captured["resume_page"] == 4


def test_ingest_passes_max_pages_to_connector(monkeypatch, tmp_path: Path):
    flow = RfeaRankingFlow()
    captured = {}

    class FakeConnector:
        def run(self, *args, **kwargs):
            captured.update(kwargs)
            return []

        def get_failures(self):
            return []

        def get_run_status(self):
            return {
                "last_success_scope_key": "",
                "last_success_page": 0,
                "stopped_on_ban": False,
                "stop_reason": "",
            }

    class FakeSink:
        def run(self, records, dest, partitions=None):
            return str(dest)

    monkeypatch.setattr(
        "src.orchestration.flows.rfea_ranking.etl.RfeaRankingConnector", lambda: FakeConnector()
    )
    monkeypatch.setattr("src.orchestration.flows.rfea_ranking.etl.JSONSink", lambda: FakeSink())
    monkeypatch.setattr(
        "src.orchestration.flows.rfea_ranking.etl._bronze_entity_dir",
        lambda: str(tmp_path / "rfea_ranking"),
    )
    monkeypatch.setitem(rfea_etl.config.paths, "bronze", str(tmp_path))

    flow._ingest(mode="season", seasons=["2025"], max_pages=1)

    assert captured["max_pages"] == 1


def test_ingest_loads_and_persists_filter_and_scope_artifacts(monkeypatch, tmp_path: Path):
    flow = RfeaRankingFlow()
    captured = {}

    bronze_dir = tmp_path / "rfea_ranking"
    state_dir = tmp_path / "rfea_ranking_state"
    (state_dir / "filters_by_season").mkdir(parents=True)
    (state_dir / "filters_ingest_status").mkdir(parents=True)
    (state_dir / "filters_by_season" / "latest.json").write_text(
        json.dumps({"2025": [{"scope_type": "ranking", "season": "2025", "event": "60ml"}]}),
        encoding="utf-8",
    )
    (state_dir / "filters_ingest_status" / "latest.json").write_text(
        json.dumps({"scope-1": {"status": "completed", "last_page_succeeded": 3}}),
        encoding="utf-8",
    )

    class FakeConnector:
        def run(self, *args, **kwargs):
            captured.update(kwargs)
            return []

        def get_failures(self):
            return []

        def get_run_status(self):
            return {
                "last_success_scope_key": "scope-2",
                "last_success_page": 5,
                "stopped_on_ban": False,
                "stop_reason": "",
            }

        def get_filters_by_season(self):
            return {"2025": [{"scope_type": "ranking", "season": "2025", "event": "200"}]}

        def get_scope_ingest_status(self):
            return {"scope-2": {"status": "valid", "last_page_succeeded": 5}}

    class FakeSink:
        def run(self, records, dest, partitions=None):
            return str(dest)

    monkeypatch.setattr(
        "src.orchestration.flows.rfea_ranking.etl.RfeaRankingConnector", lambda: FakeConnector()
    )
    monkeypatch.setattr("src.orchestration.flows.rfea_ranking.etl.JSONSink", lambda: FakeSink())
    monkeypatch.setattr(
        "src.orchestration.flows.rfea_ranking.etl._bronze_entity_dir", lambda: str(bronze_dir)
    )
    monkeypatch.setitem(rfea_etl.config.paths, "bronze", str(tmp_path))

    flow._ingest(mode="season", seasons=["2025"])

    assert captured["filters_by_season"] == {
        "2025": [{"scope_type": "ranking", "season": "2025", "event": "60ml"}]
    }
    assert captured["scope_ingest_status"] == {
        "scope-1": {"status": "completed", "last_page_succeeded": 3}
    }
    assert json.loads(
        (state_dir / "filters_by_season" / "latest.json").read_text(encoding="utf-8")
    ) == {"2025": [{"scope_type": "ranking", "season": "2025", "event": "200"}]}
    assert json.loads(
        (state_dir / "filters_ingest_status" / "latest.json").read_text(encoding="utf-8")
    ) == {"scope-2": {"status": "valid", "last_page_succeeded": 5}}


def test_ingest_uses_config_reuse_filters_and_cli_override(monkeypatch, tmp_path: Path):
    flow = RfeaRankingFlow()
    captured = []

    class FakeConnector:
        def run(self, *args, **kwargs):
            captured.append(kwargs)
            return []

        def get_failures(self):
            return []

        def get_run_status(self):
            return {
                "last_success_scope_key": "",
                "last_success_page": 0,
                "stopped_on_ban": False,
                "stop_reason": "",
            }

        def get_filters_by_season(self):
            return {}

        def get_scope_ingest_status(self):
            return {}

    class FakeSink:
        def run(self, records, dest, partitions=None):
            return str(dest)

    monkeypatch.setattr(
        "src.orchestration.flows.rfea_ranking.etl.RfeaRankingConnector", lambda: FakeConnector()
    )
    monkeypatch.setattr("src.orchestration.flows.rfea_ranking.etl.JSONSink", lambda: FakeSink())
    monkeypatch.setattr(
        "src.orchestration.flows.rfea_ranking.etl._bronze_entity_dir",
        lambda: str(tmp_path / "rfea_ranking"),
    )
    monkeypatch.setitem(rfea_etl.config.paths, "bronze", str(tmp_path))
    monkeypatch.setitem(rfea_etl.config.pipeline_config, "rfea_ranking", {"reuse_filters": True})

    flow._ingest(mode="season", seasons=["2025"])
    flow._ingest(mode="season", seasons=["2025"], reuse_filters=False)

    assert captured[0]["reuse_filters"] is True
    assert captured[1]["reuse_filters"] is False


def test_ingest_flushes_page_success_callback_without_duplicate_final_write(
    monkeypatch, tmp_path: Path
):
    flow = RfeaRankingFlow()
    writes = []

    class FakeConnector:
        def run(self, *args, **kwargs):
            kwargs["page_success_callback"](
                rows=[{"athlete_id": "A1", "page_number": 1}],
                filters_by_season={
                    "2025": [{"scope_type": "ranking", "season": "2025", "event": "60ml"}]
                },
                scope_ingest_status={"scope-1": {"status": "valid", "last_page_succeeded": 1}},
                run_status={
                    "last_success_scope_key": "scope-1",
                    "last_success_page": 1,
                    "stopped_on_ban": False,
                    "stop_reason": "",
                },
            )
            return []

        def get_failures(self):
            return []

        def get_run_status(self):
            return {
                "last_success_scope_key": "scope-1",
                "last_success_page": 1,
                "stopped_on_ban": False,
                "stop_reason": "",
            }

        def get_filters_by_season(self):
            return {"2025": [{"scope_type": "ranking", "season": "2025", "event": "60ml"}]}

        def get_scope_ingest_status(self):
            return {"scope-1": {"status": "valid", "last_page_succeeded": 1}}

    class FakeSink:
        def run(self, records, dest, partitions=None):
            writes.append((records, dest, partitions))
            return str(dest)

    monkeypatch.setattr(
        "src.orchestration.flows.rfea_ranking.etl.RfeaRankingConnector", lambda: FakeConnector()
    )
    monkeypatch.setattr("src.orchestration.flows.rfea_ranking.etl.JSONSink", lambda: FakeSink())
    monkeypatch.setattr(
        "src.orchestration.flows.rfea_ranking.etl._bronze_entity_dir",
        lambda: str(tmp_path / "rfea_ranking"),
    )
    monkeypatch.setitem(rfea_etl.config.paths, "bronze", str(tmp_path))

    flow._ingest(mode="season", seasons=["2025"])

    bronze_writes = [
        write for write in writes if "rfea_ranking" in write[1] and "failures" not in write[1]
    ]
    assert len(bronze_writes) == 1
    assert bronze_writes[0][0] == [{"athlete_id": "A1", "page_number": 1}]


def test_ingest_persists_deduplicated_athlete_base(monkeypatch, tmp_path: Path):
    flow = RfeaRankingFlow()

    records = [
        {"athlete_id": "A1", "athlete_name": "Runner One", "event_name": "60m"},
        {"athlete_id": "A1", "athlete_name": "Runner One", "event_name": "200m"},
        {"athlete_id": "A2", "athlete_name": "Runner Two", "event_name": "400m"},
    ]

    class FakeConnector:
        def run(self, *args, **kwargs):
            return records

        def get_failures(self):
            return []

        def get_run_status(self):
            return {
                "last_success_scope_key": "scope-2",
                "last_success_page": 1,
                "stopped_on_ban": False,
                "stop_reason": "",
            }

        def get_filters_by_season(self):
            return {}

        def get_scope_ingest_status(self):
            return {}

    class FakeSink:
        def run(self, records, dest, partitions=None):
            return str(dest)

    bronze_dir = tmp_path / "rfea_ranking"
    monkeypatch.setattr(
        "src.orchestration.flows.rfea_ranking.etl.RfeaRankingConnector", lambda: FakeConnector()
    )
    monkeypatch.setattr("src.orchestration.flows.rfea_ranking.etl.JSONSink", lambda: FakeSink())
    monkeypatch.setattr(
        "src.orchestration.flows.rfea_ranking.etl._bronze_entity_dir", lambda: str(bronze_dir)
    )
    monkeypatch.setitem(rfea_etl.config.paths, "bronze", str(tmp_path))

    flow._ingest(mode="season", seasons=["2025"])

    athlete_base = json.loads(
        (tmp_path / "rfea_ranking_state" / "athlete_base" / "latest.json").read_text(
            encoding="utf-8"
        )
    )
    assert athlete_base == [
        {"athlete_id": "A1", "athlete_name": "Runner One"},
        {"athlete_id": "A2", "athlete_name": "Runner Two"},
    ]


def test_ingest_persists_athlete_base_from_raw_atleta(monkeypatch, tmp_path: Path):
    flow = RfeaRankingFlow()

    records = [
        {"athlete_id": "A1", "ATLETA": "Runner One", "event_name": "60m"},
        {"athlete_id": "A2", "ATLETA": "Runner Two", "event_name": "200m"},
    ]

    class FakeConnector:
        def run(self, *args, **kwargs):
            return records

        def get_failures(self):
            return []

        def get_run_status(self):
            return {
                "last_success_scope_key": "scope-2",
                "last_success_page": 1,
                "stopped_on_ban": False,
                "stop_reason": "",
            }

        def get_filters_by_season(self):
            return {}

        def get_scope_ingest_status(self):
            return {}

    class FakeSink:
        def run(self, records, dest, partitions=None):
            return str(dest)

    bronze_dir = tmp_path / "rfea_ranking"
    monkeypatch.setattr(
        "src.orchestration.flows.rfea_ranking.etl.RfeaRankingConnector", lambda: FakeConnector()
    )
    monkeypatch.setattr("src.orchestration.flows.rfea_ranking.etl.JSONSink", lambda: FakeSink())
    monkeypatch.setattr(
        "src.orchestration.flows.rfea_ranking.etl._bronze_entity_dir", lambda: str(bronze_dir)
    )
    monkeypatch.setitem(rfea_etl.config.paths, "bronze", str(tmp_path))

    flow._ingest(mode="season", seasons=["2025"])

    athlete_base = json.loads(
        (tmp_path / "rfea_ranking_state" / "athlete_base" / "latest.json").read_text(
            encoding="utf-8"
        )
    )
    assert athlete_base == [
        {"athlete_id": "A1", "athlete_name": "Runner One"},
        {"athlete_id": "A2", "athlete_name": "Runner Two"},
    ]


def test_state_artifact_paths_resolve_under_rfea_ranking_state(monkeypatch, tmp_path: Path):
    monkeypatch.setitem(rfea_etl.config.paths, "bronze", str(tmp_path))

    assert (
        rfea_etl._filters_by_season_path()
        .replace("\\", "/")
        .endswith("rfea_ranking_state/filters_by_season/latest.json")
    )
    assert (
        rfea_etl._filters_ingest_status_path()
        .replace("\\", "/")
        .endswith("rfea_ranking_state/filters_ingest_status/latest.json")
    )
    assert (
        rfea_etl._athlete_base_path()
        .replace("\\", "/")
        .endswith("rfea_ranking_state/athlete_base/latest.json")
    )


def test_run_exports_gold_as_json_array(monkeypatch, tmp_path: Path):
    flow = RfeaRankingFlow()
    spark = config.get_spark()
    gold_df = spark.createDataFrame(
        [{"athlete_id": 1, "athlete_name": "Runner One", "event_name": "60m"}]
    )

    captured = {}

    class FakeSink:
        def run(self, data, destination, partitions=None, **kwargs):
            captured["destination"] = destination
            captured["partitions"] = partitions
            captured["format"] = kwargs.get("format")
            return str(destination)

    monkeypatch.setattr(flow, "task_bronze", lambda *args, **kwargs: None)
    monkeypatch.setattr(flow, "task_silver", lambda date=None: gold_df)
    monkeypatch.setattr(flow, "task_gold", lambda df: gold_df)
    monkeypatch.setattr("src.orchestration.flows.rfea_ranking.etl.JSONSink", lambda: FakeSink())
    monkeypatch.setattr(
        flow,
        "resolve_export_destination",
        lambda filename, profile=None: str(tmp_path / filename),
    )

    result = flow.run(layers=["silver", "gold"], export=True)

    assert result["gold"] is not None
    assert captured["format"] == "json"
    assert captured["partitions"] is None
    assert str(captured["destination"]).endswith("rfea_ranking.json")


def test_silver_handles_bronze_rows_without_optional_columns(monkeypatch):
    flow = RfeaRankingFlow()
    spark = config.get_spark()
    bronze_df = spark.createDataFrame(
        [
            {
                "CIUDAD": "Madrid",
                "ATLETA": "Runner One",
                "CLUB": "Club A",
                "F.N.": "2000-01-01",
                "FECHA": "2025-01-10",
                "FED.": "RFEA",
                "MARCA": "6.60",
                "PAÍS": "ESP",
                "POS.": "1",
                "VIENTO": "+0.1",
                "event_name": "60m",
                "source_url": "https://example.test",
                "page_number": 1,
                "filters": "{}",
                "fetched_at": "2026-05-06T00:00:00",
                "scope_key": "scope-1",
                "row_hash": "hash-1",
            }
        ]
    )

    monkeypatch.setattr(
        "src.orchestration.flows.rfea_ranking.etl.JsonConnector.run",
        lambda *args, **kwargs: bronze_df,
    )
    monkeypatch.setattr(
        "src.orchestration.flows.rfea_ranking.etl.DeltaSink.run",
        lambda *args, **kwargs: "silver.rfea_ranking",
    )

    result = flow._silver()
    row = result.collect()[0]

    assert "reaction_time" in result.columns
    assert "championship" in result.columns
    assert "athlete_id" not in result.columns
    assert row["reaction_time"] is None
    assert row["championship"] is None


def test_silver_parses_spanish_dates(monkeypatch):
    flow = RfeaRankingFlow()
    spark = config.get_spark()
    bronze_df = spark.createDataFrame(
        [
            {
                "ATLETA": "Runner One",
                "MARCA": "42:24.68",
                "F.N.": "29/04/1996",
                "FECHA": "02/08/2025",
                "event_name": "10.000m marcha",
                "source_url": "https://example.test",
                "page_number": 1,
                "filters": json.dumps(
                    {
                        "season": "2025",
                        "style": "AL",
                        "style_label": "Pista",
                        "category_key": "145",
                        "category_label": "Absoluta",
                        "master": "0",
                        "gender": "2",
                        "gender_label": "Femenino",
                        "type": "11",
                        "type_label": "Marcha",
                        "event": "a1v7Q000000twnyQAA",
                        "event_label": "10.000m marcha",
                        "event_variant": "0",
                    }
                ),
                "fetched_at": "2026-05-07T00:00:00",
                "scope_key": "scope-1",
                "row_hash": "hash-1",
            }
        ]
    )

    monkeypatch.setattr(
        "src.orchestration.flows.rfea_ranking.etl.JsonConnector.run",
        lambda *args, **kwargs: bronze_df,
    )
    monkeypatch.setattr(
        "src.orchestration.flows.rfea_ranking.etl.DeltaSink.run",
        lambda *args, **kwargs: "silver.rfea_ranking",
    )

    result = flow._silver()
    row = result.collect()[0]

    assert row["birth_date"].isoformat() == "1996-04-29"
    assert row["event_date"].isoformat() == "2025-08-02"


def test_gold_keeps_canonical_athlete_id_and_nulls(monkeypatch):
    flow = RfeaRankingFlow()
    spark = config.get_spark()
    lookup_target = _patch_athletes_lookup_target(monkeypatch)
    spark.sql(
        f"CREATE OR REPLACE TEMP VIEW {lookup_target} AS "
        "SELECT 101 AS athlete_id, 'runner one' AS alias_normalized"
    )
    silver_df = spark.createDataFrame(
        [
            {
                "athlete_name": "Runner One",
                "event_name": "60m",
                "performance_mark": "6.60",
                "reaction_time": None,
                "wind": None,
                "birth_date": None,
                "country": "ESP",
                "federation": "MAD",
                "club": "Club A",
                "championship": None,
                "position": 1,
                "city": "Madrid",
                "event_date": None,
            },
            {
                "athlete_name": "Runner Two",
                "event_name": "200m",
                "performance_mark": "21.50",
                "reaction_time": None,
                "wind": None,
                "birth_date": None,
                "country": "ESP",
                "federation": "CAT",
                "club": "Club B",
                "championship": None,
                "position": 2,
                "city": "Barcelona",
                "event_date": None,
            },
        ],
        schema=StructType(
            [
                StructField("athlete_name", StringType(), True),
                StructField("event_name", StringType(), True),
                StructField("performance_mark", StringType(), True),
                StructField("reaction_time", StringType(), True),
                StructField("wind", StringType(), True),
                StructField("birth_date", DateType(), True),
                StructField("country", StringType(), True),
                StructField("federation", StringType(), True),
                StructField("club", StringType(), True),
                StructField("championship", StringType(), True),
                StructField("position", IntegerType(), True),
                StructField("city", StringType(), True),
                StructField("event_date", DateType(), True),
            ]
        ),
    )

    captured = {}

    def fake_run(self, df, table, mode="error", **kwargs):
        captured["table"] = table
        captured["rows"] = [row.asDict() for row in df.collect()]
        return table

    monkeypatch.setattr(DeltaSink, "run", fake_run)

    try:
        flow._gold(silver_df)

        assert captured["table"] == "gold.rfea_ranking"
        assert captured["rows"][0]["athlete_id"] == 101
        assert captured["rows"][1]["athlete_id"] is None
    finally:
        spark.sql(f"DROP VIEW IF EXISTS {lookup_target}")


def test_silver_derives_dimensions_from_filters_only_bronze_rows(monkeypatch):
    flow = RfeaRankingFlow()
    spark = config.get_spark()
    bronze_df = spark.createDataFrame(
        [
            {
                "ATLETA": "Runner One",
                "MARCA": "42:24.68",
                "CLUB": "Diputación Valencia C.A.",
                "F.N.": "29/04/1996",
                "PAÍS": "ESP",
                "FED.": "AND",
                "POS.": "1",
                "CIUDAD": "Tarragona",
                "FECHA": "02/08/2025",
                "athlete_id": "0017Q00000dKWMvQAO",
                "event_name": "",
                "source_url": "https://example.test",
                "page_number": 1,
                "filters": json.dumps(
                    {
                        "season": "2025",
                        "style": "AL",
                        "style_label": "Pista",
                        "category_key": "145",
                        "category_label": "Absoluta",
                        "master": "0",
                        "gender": "2",
                        "gender_label": "Femenino",
                        "type": "11",
                        "type_label": "Marcha",
                        "event": "a1v7Q000000twnyQAA",
                        "event_label": "10.000m marcha",
                        "event_variant": "0",
                        "foreign": "1",
                    }
                ),
                "fetched_at": "2026-05-07T00:00:00",
                "scope_key": "scope-1",
                "row_hash": "hash-1",
            }
        ],
        schema=StructType(
            [
                StructField("ATLETA", StringType(), True),
                StructField("MARCA", StringType(), True),
                StructField("CLUB", StringType(), True),
                StructField("F.N.", StringType(), True),
                StructField("PAÍS", StringType(), True),
                StructField("FED.", StringType(), True),
                StructField("POS.", StringType(), True),
                StructField("CIUDAD", StringType(), True),
                StructField("FECHA", StringType(), True),
                StructField("athlete_id", StringType(), True),
                StructField("event_name", StringType(), True),
                StructField("source_url", StringType(), True),
                StructField("page_number", IntegerType(), True),
                StructField("filters", StringType(), True),
                StructField("fetched_at", StringType(), True),
                StructField("scope_key", StringType(), True),
                StructField("row_hash", StringType(), True),
            ]
        ),
    )

    monkeypatch.setattr(
        "src.orchestration.flows.rfea_ranking.etl.JsonConnector.run",
        lambda *args, **kwargs: bronze_df,
    )
    monkeypatch.setattr(
        "src.orchestration.flows.rfea_ranking.etl.DeltaSink.run",
        lambda *args, **kwargs: "silver.rfea_ranking",
    )

    result = flow._silver()
    row = result.collect()[0]

    assert row["rfea_athlete_id"] == "0017Q00000dKWMvQAO"
    assert "athlete_id" not in result.columns
    assert row["athlete_name"] == "Runner One"
    assert row["event_key"] == "a1v7Q000000twnyQAA"
    assert row["event_name"] == "10.000m marcha"
    assert row["season"] == "2025"
    assert row["event_variant"] == "0"
    assert row["style_code"] == "AL"
    assert row["style_name"] == "Pista"
    assert row["category_key"] == "145"
    assert row["category_name"] == "Absoluta"
    assert row["gender_key"] == "2"
    assert row["gender_name"] == "Femenino"
    assert row["sector_key"] == "11"
    assert row["sector_name"] == "Marcha"
    assert row["club"] == "Diputación Valencia C.A."
    assert row["main_category"] == "pista"


def test_silver_keeps_rows_without_canonical_athlete_lookup(monkeypatch):
    flow = RfeaRankingFlow()
    spark = config.get_spark()
    bronze_df = spark.createDataFrame(
        [
            {
                "athlete_id": "RFEA-9",
                "ATLETA": "Unknown Runner",
                "MARCA": "6.80",
                "event_name": "60m flat",
                "source_url": "https://example.test",
                "page_number": 1,
                "filters": json.dumps(
                    {
                        "season": "2025",
                        "style": "PC",
                        "style_label": "Short track",
                        "category_key": "145",
                        "category_label": "Absoluta",
                        "master": "0",
                        "gender": "2",
                        "gender_label": "Femenino",
                        "type": "4",
                        "type_label": "Velocidad",
                        "event": "evt-9",
                        "event_label": "60m ST",
                        "event_variant": "1",
                    }
                ),
                "fetched_at": "2026-05-07T00:00:00",
                "scope_key": "scope-9",
                "row_hash": "hash-9",
            }
        ]
    )

    monkeypatch.setattr(
        "src.orchestration.flows.rfea_ranking.etl.JsonConnector.run",
        lambda *args, **kwargs: bronze_df,
    )
    monkeypatch.setattr(
        "src.orchestration.flows.rfea_ranking.etl.DeltaSink.run",
        lambda *args, **kwargs: "silver.rfea_ranking",
    )

    result = flow._silver()
    row = result.collect()[0]

    assert row["rfea_athlete_id"] == "RFEA-9"
    assert "athlete_id" not in result.columns
    assert row["athlete_name"] == "Unknown Runner"
    assert row["event_key"] == "evt-9"
    assert row["event_name"] == "60m flat"
    assert row["season"] == "2025"

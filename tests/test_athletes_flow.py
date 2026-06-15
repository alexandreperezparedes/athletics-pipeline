"""Tests for AthletesFlow."""
import csv
import sys
from pathlib import Path

import pyspark.sql.functions as sf
import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))

from src.orchestration.flows.athletes.etl import AthletesFlow


@pytest.fixture(autouse=True)
def reset_athlete_tables():
    """Drop derived tables and the ingestion log between tests so each test
    starts from a clean slate (hash-dedup would otherwise skip re-ingest)."""
    from src.utils.config import config

    spark = config.get_spark()
    spark.sql("DROP TABLE IF EXISTS silver.athletes")
    spark.sql("DROP TABLE IF EXISTS gold.athletes")
    spark.sql("DROP TABLE IF EXISTS bronze.raw_ingestion_log")
    yield


@pytest.fixture
def tmp_raw_csv(tmp_path):
    """Create an invented athletes CSV in tmp_path/raw/athletes/.

    Three rows that exercise: pipe-separated multi-alias, single alias,
    and missing lastname/aliases.
    """
    raw_dir = tmp_path / "raw" / "athletes"
    raw_dir.mkdir(parents=True)
    csv_path = raw_dir / "athletes.csv"
    rows = [
        {
            "id": "1",
            "is_active": "true",
            "name_viz": "Alex",
            "full_name": "Alex Smith",
            "name": "Alex",
            "lastname": "Smith",
            "gender_short": "F",
            "gender": "Female",
            "year": "2000",
            "profile": "Jumper",
            "aliases": "ali smith",
        },
        {
            "id": "2",
            "is_active": "false",
            "name_viz": "Maria",
            "full_name": "Maria García",
            "name": "Maria",
            "lastname": "García",
            "gender_short": "F",
            "gender": "Female",
            "year": "2001",
            "profile": "Sprinter",
            "aliases": "mari g|maru",
        },
        {
            "id": "3",
            "is_active": "true",
            "name_viz": "Sam",
            "full_name": "Sam",
            "name": "Sam",
            "lastname": "",
            "gender_short": "M",
            "gender": "Male",
            "year": "",
            "profile": "Jumper",
            "aliases": "",
        },
    ]
    fieldnames = list(rows[0].keys())
    with csv_path.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames, delimiter=";")
        writer.writeheader()
        writer.writerows(rows)
    return tmp_path


class TestAthletesFlowBronze:
    def test_bronze_copies_raw_csv_to_partition(self, tmp_raw_csv):
        flow = AthletesFlow()
        result = flow.run(
            layers=["bronze"],
            raw_base=str(tmp_raw_csv / "raw"),
            bronze_base=str(tmp_raw_csv / "bronze"),
            dependencies=False,
        )
        bronze_dir = tmp_raw_csv / "bronze" / "athletes"
        partitions = [
            p for p in bronze_dir.iterdir() if p.is_dir() and p.name.startswith("partition=")
        ]
        assert len(partitions) == 1
        files = list(partitions[0].iterdir())
        assert any(f.name == "athletes.csv" for f in files)
        assert "bronze" in result
        assert len(result["bronze"]) == 1


class TestAthletesFlowSilver:
    def test_silver_explodes_aliases_per_row(self, tmp_raw_csv):
        from src.utils.config import config

        flow = AthletesFlow()
        flow.run(
            layers=["bronze", "silver"],
            raw_base=str(tmp_raw_csv / "raw"),
            bronze_base=str(tmp_raw_csv / "bronze"),
            dependencies=False,
        )
        silver = config.get_spark().table("silver.athletes")

        rows = silver.filter(sf.col("athlete_id") == 1).collect()
        normalized = sorted(r["alias_normalized"] for r in rows)
        assert normalized == ["alex smith", "ali smith"]

        sam = silver.filter(sf.col("athlete_id") == 3).collect()
        sam_normalized = sorted({r["alias_normalized"] for r in sam})
        assert sam_normalized == ["sam"]

    def test_silver_does_not_map_name_components(self, tmp_raw_csv):
        from src.utils.config import config

        flow = AthletesFlow()
        flow.run(
            layers=["bronze", "silver"],
            raw_base=str(tmp_raw_csv / "raw"),
            bronze_base=str(tmp_raw_csv / "bronze"),
            dependencies=False,
        )
        silver = config.get_spark().table("silver.athletes")

        component_aliases = (
            silver.filter(sf.col("alias_normalized").isin("alex", "smith", "maria", "garcia"))
            .select("alias_normalized")
            .collect()
        )
        assert component_aliases == []

    def test_silver_multi_alias_pipe_separated_explodes_correctly(self, tmp_raw_csv):
        from src.utils.config import config

        flow = AthletesFlow()
        flow.run(
            layers=["bronze", "silver"],
            raw_base=str(tmp_raw_csv / "raw"),
            bronze_base=str(tmp_raw_csv / "bronze"),
            dependencies=False,
        )
        silver = config.get_spark().table("silver.athletes")

        rows = (
            silver.filter(sf.col("athlete_id") == 2)
            .filter(sf.col("alias_source") == "aliases")
            .collect()
        )
        aliases_only = sorted(r["alias_normalized"] for r in rows)
        assert aliases_only == ["mari g", "maru"]

    def test_silver_keeps_active_flag_on_alias_rows(self, tmp_raw_csv):
        from src.utils.config import config

        flow = AthletesFlow()
        flow.run(
            layers=["bronze", "silver"],
            raw_base=str(tmp_raw_csv / "raw"),
            bronze_base=str(tmp_raw_csv / "bronze"),
            dependencies=False,
        )
        silver = config.get_spark().table("silver.athletes")

        active_values = {
            row["athlete_id"]: row["is_active"]
            for row in silver.select("athlete_id", "is_active").distinct().collect()
        }
        assert active_values == {1: True, 2: False, 3: True}


class TestAthletesFlowGold:
    def test_gold_one_row_per_athlete(self, tmp_raw_csv):
        from src.utils.config import config

        flow = AthletesFlow()
        flow.run(
            layers=["bronze", "silver", "gold"],
            raw_base=str(tmp_raw_csv / "raw"),
            bronze_base=str(tmp_raw_csv / "bronze"),
            dependencies=False,
        )
        gold = config.get_spark().table("gold.athletes")
        assert gold.count() == 3
        assert "id" in gold.columns
        assert "full_name" in gold.columns
        assert "aliases" not in gold.columns

    def test_gold_id_and_year_are_integers(self, tmp_raw_csv):
        from src.utils.config import config

        flow = AthletesFlow()
        flow.run(
            layers=["bronze", "silver", "gold"],
            raw_base=str(tmp_raw_csv / "raw"),
            bronze_base=str(tmp_raw_csv / "bronze"),
            dependencies=False,
        )
        gold = config.get_spark().table("gold.athletes")
        assert gold.schema["id"].dataType.typeName() == "integer"
        assert gold.schema["year"].dataType.typeName() == "integer"

    def test_gold_keeps_active_flag(self, tmp_raw_csv):
        from src.utils.config import config

        flow = AthletesFlow()
        flow.run(
            layers=["bronze", "silver", "gold"],
            raw_base=str(tmp_raw_csv / "raw"),
            bronze_base=str(tmp_raw_csv / "bronze"),
            dependencies=False,
        )
        gold = config.get_spark().table("gold.athletes")

        active_values = {
            row["id"]: row["is_active"]
            for row in gold.select("id", "is_active").collect()
        }
        assert active_values == {1: True, 2: False, 3: True}


class TestCascade:
    def test_athletes_registers_rfea_ranking_gold_cascade(self):
        factories = {dependant.flow_factory: dependant for dependant in AthletesFlow.dependants}

        assert AthletesFlow._rfea_ranking_factory in factories
        assert factories[AthletesFlow._rfea_ranking_factory].triggered_by_layer == "silver"
        assert factories[AthletesFlow._rfea_ranking_factory].layers_to_run == ["gold"]

    def test_athletes_registers_jump_results_gold_cascade(self):
        factories = {dependant.flow_factory: dependant for dependant in AthletesFlow.dependants}

        assert AthletesFlow._jump_results_factory in factories
        assert factories[AthletesFlow._jump_results_factory].triggered_by_layer == "silver"
        assert factories[AthletesFlow._jump_results_factory].layers_to_run == ["gold"]

    def test_athletes_silver_cascades_to_dependants(self, tmp_raw_csv, monkeypatch):
        """When AthletesFlow runs silver, registered dependants fire with their configured layers."""
        from src.orchestration.core.base_flow import Dependant

        invocations: list = []

        class FakeFlow:
            def __init__(self, name: str) -> None:
                self.name = name

            def run(self, **kwargs):
                invocations.append((self.name, kwargs))

        fake_dependants = [
            Dependant(lambda: FakeFlow("sprint_trials"), "silver", ["gold"]),
            Dependant(lambda: FakeFlow("adr"), "silver", ["gold"]),
            Dependant(lambda: FakeFlow("rfea_ranking"), "silver", ["gold"]),
            Dependant(lambda: FakeFlow("jump_results"), "silver", ["gold"]),
        ]
        monkeypatch.setattr(AthletesFlow, "dependants", fake_dependants)

        AthletesFlow().run(
            layers=["bronze", "silver"],
            raw_base=str(tmp_raw_csv / "raw"),
            bronze_base=str(tmp_raw_csv / "bronze"),
        )

        names = [name for name, _ in invocations]
        assert "sprint_trials" in names
        assert "adr" in names
        assert invocations == [
            ("sprint_trials", {"layers": ["gold"], "dependencies": False}),
            ("adr", {"layers": ["gold"], "dependencies": False}),
            ("rfea_ranking", {"layers": ["gold"], "dependencies": False}),
            ("jump_results", {"layers": ["gold"], "dependencies": False}),
        ]

    def test_athletes_silver_can_skip_cascade(self, tmp_raw_csv, monkeypatch):
        from src.orchestration.core.base_flow import Dependant

        invocations: list = []

        class FakeFlow:
            def run(self, **kwargs):
                invocations.append(kwargs)

        monkeypatch.setattr(
            AthletesFlow,
            "dependants",
            [Dependant(lambda: FakeFlow(), "silver", ["gold"])],
        )

        AthletesFlow().run(
            layers=["bronze", "silver"],
            raw_base=str(tmp_raw_csv / "raw"),
            bronze_base=str(tmp_raw_csv / "bronze"),
            dependencies=False,
        )

        assert invocations == []

    def test_athletes_bronze_only_does_not_cascade(self, tmp_raw_csv, monkeypatch):
        """Cascade fires only when the trigger layer (silver) is in executed layers."""
        from src.orchestration.core.base_flow import Dependant

        invocations: list = []

        class FakeFlow:
            def run(self, **kwargs):
                invocations.append(kwargs)

        monkeypatch.setattr(
            AthletesFlow,
            "dependants",
            [Dependant(lambda: FakeFlow(), "silver", ["gold"])],
        )

        AthletesFlow().run(
            layers=["bronze"],
            raw_base=str(tmp_raw_csv / "raw"),
            bronze_base=str(tmp_raw_csv / "bronze"),
        )
        assert invocations == []

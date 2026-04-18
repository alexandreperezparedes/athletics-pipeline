"""Tests for sprint_trials silver step transformations."""
import sys
from pathlib import Path

import pytest
import pyspark.sql.functions as sf

sys.path.insert(0, str(Path(__file__).parent.parent))

from src.utils.config import config


@pytest.fixture(scope="module")
def spark():
    return config.get_spark()


@pytest.fixture(scope="module")
def sample_bronze_df(spark):
    data = [
        ("2025/11/17 20:40:06", "0.12", "9.43", "Martin 70-71-150"),
        ("2025/11/17 20:37:58", "0.11", "8.85", "Juan 70-71-150"),
        ("2025/11/17 20:35:51", "0.10", "10.31", "Corredoira 220-221-300"),
        ("2025/11/17 20:35:51", "0.10", "10.31", "Corredoira 220-221-300"),  # duplicate
    ]
    return spark.createDataFrame(data, ["Date", "Split", "Finish", "Comment"])


class TestSprintTrialsSilverSteps:
    def test_cast_step_converts_split_and_finish_to_double(self, spark, sample_bronze_df):
        from src.orchestration.flows.sprint_trials.queries import SPRINT_TRIALS_STEPS
        from src.orchestration.flows.sprint_trials.etl import _normalize_v1_format
        normalized = _normalize_v1_format(sample_bronze_df)
        cast_step = SPRINT_TRIALS_STEPS["sprint_trials"]["silver"][0]
        result = cast_step.run(normalized, "sprint_trials")
        assert result.schema["split_time"].dataType.simpleString() == "double"
        assert result.schema["finish_time"].dataType.simpleString() == "double"
        assert "Split" not in result.columns
        assert "Finish" not in result.columns

    def test_cast_step_preserves_other_columns(self, spark):
        from src.orchestration.flows.sprint_trials.queries import SPRINT_TRIALS_STEPS
        from src.orchestration.flows.sprint_trials.etl import _normalize_v1_format
        data = [("2025/11/17 20:40:06", "0.12", "9.43", "Martin 70-71-150")]
        raw = spark.createDataFrame(data, ["Date", "Split", "Finish", "Comment"])
        normalized = _normalize_v1_format(raw)
        result = SPRINT_TRIALS_STEPS["sprint_trials"]["silver"][0].run(normalized, "sprint_trials")
        assert "Date" in result.columns
        assert "athlete_name" in result.columns
        assert "test_name" in result.columns
        assert "start_distance" in result.columns

    def test_tabla_distance_map_has_tabla_key(self):
        from src.orchestration.flows.sprint_trials.queries import TABLA_DISTANCE_MAP
        assert "tabla" in TABLA_DISTANCE_MAP
        assert TABLA_DISTANCE_MAP["tabla"] == (-20, -10, 0)

    def test_silver_steps_has_only_cast_step(self):
        from src.orchestration.flows.sprint_trials.queries import SPRINT_TRIALS_STEPS
        from src.etl.steps import CastStep
        silver_steps = SPRINT_TRIALS_STEPS["sprint_trials"]["silver"]
        assert len(silver_steps) == 1
        assert isinstance(silver_steps[0], CastStep)

    def test_gold_steps_list_is_empty(self):
        from src.orchestration.flows.sprint_trials.queries import SPRINT_TRIALS_STEPS
        assert SPRINT_TRIALS_STEPS["sprint_trials"]["gold"] == []


class TestNormalizeV1Format:
    @pytest.fixture
    def v1_df(self, spark):
        data = [
            ("2025/11/17 20:40:06", "0.12", "9.43", "Martin 70-71-150"),
            ("2025/11/17 20:35:51", "0.10", "10.31", "Corredoira 220-221-300"),
            ("2025/11/17 20:28:22", "4.93", "7.69", "Saray 1-31-51"),
        ]
        return spark.createDataFrame(data, ["Date", "Split", "Finish", "Comment"])

    def test_extracts_athlete_name(self, v1_df):
        from src.orchestration.flows.sprint_trials.etl import _normalize_v1_format
        result = _normalize_v1_format(v1_df)
        martin = result.filter("athlete_name = 'Martin'").first()
        assert martin is not None

    def test_extracts_distances(self, v1_df):
        from src.orchestration.flows.sprint_trials.etl import _normalize_v1_format
        result = _normalize_v1_format(v1_df)
        row = result.filter("athlete_name = 'Corredoira'").first()
        assert row["start_distance"] == 220
        assert row["split_distance"] == 221
        assert row["end_distance"] == 300

    def test_test_name_carrera_lanzada_when_start_gt_one(self, v1_df):
        from src.orchestration.flows.sprint_trials.etl import _normalize_v1_format
        result = _normalize_v1_format(v1_df)
        row = result.filter("athlete_name = 'Martin'").first()
        assert row["test_name"] == "carrera lanzada"

    def test_test_name_carrera_when_start_lte_one(self, v1_df):
        from src.orchestration.flows.sprint_trials.etl import _normalize_v1_format
        result = _normalize_v1_format(v1_df)
        row = result.filter("athlete_name = 'Saray'").first()
        assert row["test_name"] == "carrera"

    def test_handles_multi_word_athlete_name(self, spark):
        from src.orchestration.flows.sprint_trials.etl import _normalize_v1_format
        data = [("2025/11/17", "0.12", "9.43", "Jose Maria 0-30-60")]
        df = spark.createDataFrame(data, ["Date", "Split", "Finish", "Comment"])
        result = _normalize_v1_format(df)
        assert result.first()["athlete_name"] == "Jose Maria"

    def test_handles_extra_whitespace_in_comment(self, spark):
        from src.orchestration.flows.sprint_trials.etl import _normalize_v1_format
        data = [("2025/11/17", "0.12", "9.43", "Martin  70-71-150")]
        df = spark.createDataFrame(data, ["Date", "Split", "Finish", "Comment"])
        result = _normalize_v1_format(df)
        assert result.first()["athlete_name"] == "Martin"

    def test_output_columns(self, v1_df):
        from src.orchestration.flows.sprint_trials.etl import _normalize_v1_format
        result = _normalize_v1_format(v1_df)
        expected = {"Date", "Split", "Finish", "athlete_name", "test_name",
                    "start_distance", "split_distance", "end_distance"}
        assert set(result.columns) == expected


class TestNormalizeV2Format:
    @pytest.fixture
    def v2_df(self, spark):
        data = [
            ("Ari", "Carrera tabla standard",   "2026/04/17 20:23:05", "1.39", "2.82", ""),
            ("Ari", "Carrera tabla +2 apoyos",  "2026/04/17 20:51:15", "1.34", "2.78", ""),
            ("Ari", "Carre tabla -2 apoyos",    "2026/04/17 20:34:28", "1.44", "2.84", ""),
        ]
        return spark.createDataFrame(
            data, ["Athlete", "Test", "Date", "Split", "Finish", "Comment"]
        )

    def test_athlete_name_from_athlete_column(self, v2_df):
        from src.orchestration.flows.sprint_trials.etl import _normalize_v2_format
        result = _normalize_v2_format(v2_df, {"tabla": (-20, -10, 0)}, lambda _: None)
        assert all(r["athlete_name"] == "Ari" for r in result.collect())

    def test_carre_tabla_typo_fixed(self, v2_df):
        from src.orchestration.flows.sprint_trials.etl import _normalize_v2_format
        result = _normalize_v2_format(v2_df, {"tabla": (-20, -10, 0)}, lambda _: None)
        test_names = {r["test_name"] for r in result.collect()}
        assert "Carre tabla -2 apoyos" not in test_names
        assert "Carrera tabla -2 apoyos" in test_names

    def test_tabla_distances_applied(self, v2_df):
        from src.orchestration.flows.sprint_trials.etl import _normalize_v2_format
        result = _normalize_v2_format(v2_df, {"tabla": (-20, -10, 0)}, lambda _: None)
        for row in result.collect():
            assert row["start_distance"] == -20
            assert row["split_distance"] == -10
            assert row["end_distance"] == 0

    def test_unknown_test_sets_null_distances(self, spark):
        from src.orchestration.flows.sprint_trials.etl import _normalize_v2_format
        data = [("Ari", "Unknown Test", "2026/04/17", "1.39", "2.82", "")]
        df = spark.createDataFrame(
            data, ["Athlete", "Test", "Date", "Split", "Finish", "Comment"]
        )
        result = _normalize_v2_format(df, {"tabla": (-20, -10, 0)}, lambda _: None)
        row = result.first()
        assert row["start_distance"] is None
        assert row["split_distance"] is None
        assert row["end_distance"] is None

    def test_unknown_test_emits_warning(self, spark):
        from src.orchestration.flows.sprint_trials.etl import _normalize_v2_format
        data = [("Ari", "Unknown Test", "2026/04/17", "1.39", "2.82", "")]
        df = spark.createDataFrame(
            data, ["Athlete", "Test", "Date", "Split", "Finish", "Comment"]
        )
        warnings: list[str] = []
        _normalize_v2_format(df, {"tabla": (-20, -10, 0)}, warnings.append)
        assert len(warnings) == 1
        assert "Unknown Test" in warnings[0]

    def test_output_columns(self, v2_df):
        from src.orchestration.flows.sprint_trials.etl import _normalize_v2_format
        result = _normalize_v2_format(v2_df, {"tabla": (-20, -10, 0)}, lambda _: None)
        expected = {"Date", "Split", "Finish", "athlete_name", "test_name",
                    "start_distance", "split_distance", "end_distance"}
        assert set(result.columns) == expected


class TestSprintTrialsBronze:
    def test_bronze_delegates_to_raw_ingestor(self, tmp_path):
        """_sprint_trials_bronze returns a list (possibly empty) without raising."""
        from src.orchestration.flows.sprint_trials.etl import _sprint_trials_bronze
        raw_dir = tmp_path / "raw" / "sprint_trials"
        raw_dir.mkdir(parents=True)
        bronze_dir = tmp_path / "bronze"
        result = _sprint_trials_bronze(raw_base=str(tmp_path / "raw"), bronze_base=str(bronze_dir))
        assert isinstance(result, list)


class TestSprintTrialsSilverIntegration:
    def test_unified_schema_from_v1_format(self, spark):
        from src.orchestration.flows.sprint_trials.etl import _normalize_v1_format
        from src.orchestration.flows.sprint_trials.queries import SPRINT_TRIALS_STEPS
        data = [("2025/11/17 20:40:06", "0.12", "9.43", "Martin 70-71-150")]
        df = spark.createDataFrame(data, ["Date", "Split", "Finish", "Comment"])
        normalized = _normalize_v1_format(df)
        cast_step = SPRINT_TRIALS_STEPS["sprint_trials"]["silver"][0]
        result = cast_step.run(normalized, "sprint_trials")
        assert result.schema["split_time"].dataType.simpleString() == "double"
        assert result.schema["finish_time"].dataType.simpleString() == "double"
        assert "athlete_name" in result.columns
        assert "test_name" in result.columns

    def test_unified_schema_from_v2_format(self, spark):
        from src.orchestration.flows.sprint_trials.etl import _normalize_v2_format
        from src.orchestration.flows.sprint_trials.queries import SPRINT_TRIALS_STEPS, TABLA_DISTANCE_MAP
        data = [("Ari", "Carrera tabla standard", "2026/04/17 20:23:05", "1.39", "2.82", "")]
        df = spark.createDataFrame(
            data, ["Athlete", "Test", "Date", "Split", "Finish", "Comment"]
        )
        normalized = _normalize_v2_format(df, TABLA_DISTANCE_MAP, lambda _: None)
        cast_step = SPRINT_TRIALS_STEPS["sprint_trials"]["silver"][0]
        result = cast_step.run(normalized, "sprint_trials")
        assert result.schema["split_time"].dataType.simpleString() == "double"
        assert result.schema["finish_time"].dataType.simpleString() == "double"
        assert result.first()["athlete_name"] == "Ari"
        assert result.first()["start_distance"] == -20

    def test_mixed_format_union_produces_all_rows(self, spark):
        from src.orchestration.flows.sprint_trials.etl import (
            _normalize_v1_format, _normalize_v2_format,
        )
        from src.orchestration.flows.sprint_trials.queries import TABLA_DISTANCE_MAP
        v1_data = [("2025/11/17", "0.12", "9.43", "Martin 70-71-150")]
        v2_data = [("Ari", "Carrera tabla standard", "2026/04/17", "1.39", "2.82", "")]
        v1_df = spark.createDataFrame(v1_data, ["Date", "Split", "Finish", "Comment"])
        v2_df = spark.createDataFrame(
            v2_data, ["Athlete", "Test", "Date", "Split", "Finish", "Comment"]
        )
        combined = _normalize_v1_format(v1_df).unionByName(
            _normalize_v2_format(v2_df, TABLA_DISTANCE_MAP, lambda _: None)
        )
        assert combined.count() == 2
        athletes = {r["athlete_name"] for r in combined.collect()}
        assert athletes == {"Martin", "Ari"}


class TestReadBronze:
    def test_mixed_format_partition_preserves_all_columns(self, tmp_path, spark):
        """Both Athlete (v2) and Comment (v1) columns survive with correct data."""
        import csv
        partition = tmp_path / "sprint_trials" / "partition=20260418"
        partition.mkdir(parents=True)

        v1_file = partition / "a_v1.csv"
        with open(v1_file, "w", newline="") as f:
            writer = csv.writer(f)
            writer.writerow(["Date", "Split", "Finish", "Comment"])
            writer.writerow(["2025/11/17 20:40:06", "0.12", "9.43", "Martin 70-71-150"])

        v2_file = partition / "z_v2.csv"
        with open(v2_file, "w", newline="") as f:
            writer = csv.writer(f)
            writer.writerow(["Athlete", "Test", "Date", "Split", "Finish", "Comment"])
            writer.writerow(["Ari", "Carrera tabla standard", "2026/04/17", "1.39", "2.82", ""])

        from src.orchestration.flows.sprint_trials import etl as etl_mod
        original_bronze_dir = etl_mod._bronze_dir

        def _patched_bronze_dir():
            return str(tmp_path)

        etl_mod._bronze_dir = _patched_bronze_dir
        try:
            df = etl_mod._read_bronze(date="20260418")
            assert "Athlete" in df.columns
            assert "Test" in df.columns
            assert "Comment" in df.columns
            assert df.count() == 2
            v1_row = df.filter(sf.col("Date").contains("2025")).first()
            v2_row = df.filter(sf.col("Date").contains("2026")).first()
            assert v1_row is not None, "V1 format row (2025 date) should exist"
            assert v2_row is not None, "V2 format row (2026 date) should exist"
            assert v1_row["Athlete"] is None
            assert v2_row["Athlete"] == "Ari", f"V2 Athlete should be 'Ari', got {v2_row['Athlete']}"
            assert v2_row["Test"] == "Carrera tabla standard", f"V2 Test should be 'Carrera tabla standard', got {v2_row['Test']}"
        finally:
            etl_mod._bronze_dir = original_bronze_dir
